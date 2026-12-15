"""Retrieval evaluation segmented by popularity tier (user tier x item tier).

Pure pandas / numpy (no TensorFlow) so it can be unit tested quickly.

Tiers follow the recommendation audit: ids are ranked by their number of training
interactions, then split into top 1 %, 1-10 %, 10-50 % and the bottom 50 %.
Ids absent from the training data are put in an extra "unseen" tier (cold start).

For every (user tier, item tier) cell we measure Recall@k of:
- the two-tower model (from its top-k predictions),
- a popularity baseline (items ranked by training interactions),
- a random baseline (exact expectation, no sampling noise),
all on the same candidate corpus and with the same rule: items the user already
interacted with in training can never be recommended.
"""

from typing import Dict, Iterable, List, Optional, Sequence

import numpy as np
import pandas as pd

TIER_BOUNDS: Sequence[float] = (0.01, 0.10, 0.50)
TIER_LABELS: Sequence[str] = ("top_1", "1_10", "10_50", "tail_50")
UNSEEN = "unseen"


def assign_tiers(
    counts: pd.Series,
    bounds: Sequence[float] = TIER_BOUNDS,
    labels: Sequence[str] = TIER_LABELS,
) -> pd.Series:
    """Map each id to its popularity tier.

    Args:
        counts: index = id, values = number of training interactions.
        bounds: upper bounds of the rank percentiles of each tier except the last one.
        labels: one label per tier (len(bounds) + 1).

    Returns:
        pd.Series indexed by id with the tier label. Ties are broken by a stable sort.
    """
    if len(labels) != len(bounds) + 1:
        raise ValueError("labels must contain one more element than bounds")
    if counts.empty:
        return pd.Series(dtype=object)
    ordered = counts.sort_values(ascending=False, kind="mergesort")
    rank_pct = np.arange(1, len(ordered) + 1) / len(ordered)
    edges = np.asarray(list(bounds) + [1.0])
    tier_index = np.searchsorted(edges, rank_pct, side="left")
    return pd.Series(np.asarray(labels)[tier_index], index=ordered.index)


def tier_stats(counts: pd.Series, tiers: pd.Series) -> List[Dict]:
    """Number of ids, interactions and mean interactions per id, for each tier."""
    df = pd.DataFrame({"count": counts, "tier": tiers.reindex(counts.index)})
    out = []
    for tier, g in df.groupby("tier", sort=False):
        out.append(
            {
                "tier": tier,
                "n_ids": int(len(g)),
                "n_interactions": int(g["count"].sum()),
                "mean_per_id": float(g["count"].mean()),
            }
        )
    return out


def _seen_pairs(train: pd.DataFrame) -> pd.DataFrame:
    return train[["user_id", "item_id"]].drop_duplicates()


def _eligible_test(test: pd.DataFrame, users: Iterable[str]) -> pd.DataFrame:
    users = pd.Index(pd.unique(pd.Series(list(users))))
    out = test[["user_id", "item_id"]].drop_duplicates()
    return out[out["user_id"].isin(users)].reset_index(drop=True)


def _mark_seen(test: pd.DataFrame, train: pd.DataFrame) -> pd.Series:
    merged = test.merge(
        _seen_pairs(train), on=["user_id", "item_id"], how="left", indicator=True
    )
    return (merged["_merge"] == "both").to_numpy()


def hits_from_predictions(
    test: pd.DataFrame, predictions: pd.DataFrame, k: int
) -> pd.DataFrame:
    """1 if the test item is in the user's top-k predictions (by descending score), else 0.

    `predictions` must already exclude training items (as `generate_predictions` does).
    Only users present in `predictions` are evaluated.
    """
    test = _eligible_test(test, predictions["user_id"].unique())
    top = (
        predictions.sort_values(
            ["user_id", "score"], ascending=[True, False], kind="mergesort"
        )
        .drop_duplicates(["user_id", "item_id"])
        .groupby("user_id", sort=False)
        .head(k)[["user_id", "item_id"]]
    )
    merged = test.merge(top, on=["user_id", "item_id"], how="left", indicator=True)
    return test.assign(hit=(merged["_merge"] == "both").astype(float).to_numpy())


def hits_popularity(
    test: pd.DataFrame,
    train: pd.DataFrame,
    corpus: Sequence[str],
    users: Iterable[str],
    k: int,
) -> pd.DataFrame:
    """Popularity baseline: corpus items ranked by training interactions (ties: stable order),
    training items of the user removed, top-k kept.

    Computed without materialising the per-user lists: test item i (rank position p_i in the
    popularity list) is recommended to user u iff i was not seen by u and
    p_i - |{seen items of u ranked before i}| < k.
    """
    test = _eligible_test(test, users)
    corpus = pd.Index(pd.unique(pd.Series(list(corpus))))
    counts = train.groupby("item_id").size().reindex(corpus).fillna(0)
    ranked = counts.sort_values(ascending=False, kind="mergesort")
    position = pd.Series(np.arange(len(ranked)), index=ranked.index)

    seen = _seen_pairs(train)
    seen = seen[
        seen["item_id"].isin(position.index) & seen["user_id"].isin(test["user_id"])
    ]

    user_codes = pd.Index(pd.unique(test["user_id"]))
    stride = len(ranked) + 1
    seen_keys = np.sort(
        user_codes.get_indexer(seen["user_id"]).astype(np.int64) * stride
        + position.reindex(seen["item_id"]).to_numpy().astype(np.int64)
    )

    in_corpus = test["item_id"].isin(position.index).to_numpy()
    pos = position.reindex(test["item_id"]).fillna(-1).to_numpy().astype(np.int64)
    base = user_codes.get_indexer(test["user_id"]).astype(np.int64) * stride
    seen_before = np.searchsorted(seen_keys, base + pos, side="left") - np.searchsorted(
        seen_keys, base, side="left"
    )
    already_seen = _mark_seen(test, train)
    hit = in_corpus & ~already_seen & ((pos - seen_before) < k)
    return test.assign(hit=hit.astype(float))


def hits_random(
    test: pd.DataFrame,
    train: pd.DataFrame,
    corpus: Sequence[str],
    users: Iterable[str],
    k: int,
) -> pd.DataFrame:
    """Random baseline as an exact expectation: k items drawn without replacement among the
    corpus items the user has not seen, so P(hit) = min(1, k / n_unseen_corpus_items)."""
    test = _eligible_test(test, users)
    corpus = pd.Index(pd.unique(pd.Series(list(corpus))))
    seen = _seen_pairs(train)
    seen_in_corpus = seen[seen["item_id"].isin(corpus)].groupby("user_id").size()
    available = (
        len(corpus) - seen_in_corpus.reindex(test["user_id"]).fillna(0).to_numpy()
    )
    prob = np.minimum(1.0, k / np.maximum(available, 1))
    eligible = test["item_id"].isin(corpus).to_numpy() & ~_mark_seen(test, train)
    return test.assign(hit=np.where(eligible, prob, 0.0))


def per_user_recall(
    hits: pd.DataFrame, user_tiers: pd.Series, item_tiers: pd.Series
) -> pd.DataFrame:
    """Recall per (user tier, item tier, user): hits / relevant test items of that item tier."""
    df = hits.assign(
        user_tier=hits["user_id"].map(user_tiers).fillna(UNSEEN),
        item_tier=hits["item_id"].map(item_tiers).fillna(UNSEEN),
    )
    out = (
        df.groupby(["user_tier", "item_tier", "user_id"], sort=False)
        .agg(n_relevant=("hit", "size"), n_hit=("hit", "sum"))
        .reset_index()
    )
    out["recall"] = out["n_hit"] / out["n_relevant"]
    return out


def aggregate_cells(
    per_user: pd.DataFrame, n_boot: int = 200, seed: int = 0
) -> pd.DataFrame:
    """Mean recall per cell (users weighted equally) with a 95 % bootstrap CI over users."""
    rng = np.random.default_rng(seed)
    rows = []
    for (user_tier, item_tier), g in per_user.groupby(
        ["user_tier", "item_tier"], sort=False
    ):
        r = g["recall"].to_numpy(dtype=float)
        n = len(r)
        mean = float(r.mean())
        if n >= 2 and n_boot > 0:
            boots = np.fromiter(
                (r[rng.integers(0, n, n)].mean() for _ in range(n_boot)),
                dtype=float,
                count=n_boot,
            )
            low, high = np.percentile(boots, [2.5, 97.5])
        else:
            low = high = mean
        rows.append(
            {
                "user_tier": user_tier,
                "item_tier": item_tier,
                "n_users": int(n),
                "n_relevant": int(g["n_relevant"].sum()),
                "recall": mean,
                "ci_low": float(low),
                "ci_high": float(high),
            }
        )
    return pd.DataFrame(rows)


def evaluate_by_tier(
    test: pd.DataFrame,
    train_interactions: pd.DataFrame,
    predictions: pd.DataFrame,
    k_list: Sequence[int],
    n_boot: int = 200,
    seed: int = 0,
    meta: Optional[Dict] = None,
) -> Dict:
    """Full tier report, JSON-serialisable.

    Args:
        test: test interactions (user_id, item_id).
        train_interactions: training interactions, one row per interaction (duplicates kept,
            they define the popularity counts and the tiers).
        predictions: model predictions (user_id, item_id, score), training items excluded.
        k_list: cut-offs to evaluate.
    """
    user_counts = train_interactions.groupby("user_id").size()
    item_counts = train_interactions.groupby("item_id").size()
    user_tiers = assign_tiers(user_counts)
    item_tiers = assign_tiers(item_counts)

    users = predictions["user_id"].unique()
    corpus = test["item_id"].unique()

    cells = []
    for k in k_list:
        methods = {
            "model": hits_from_predictions(test, predictions, k),
            "popularity": hits_popularity(test, train_interactions, corpus, users, k),
            "random": hits_random(test, train_interactions, corpus, users, k),
        }
        aggregated = {
            name: aggregate_cells(
                per_user_recall(h, user_tiers, item_tiers), n_boot, seed
            )
            for name, h in methods.items()
        }
        base = aggregated["model"][["user_tier", "item_tier", "n_users", "n_relevant"]]
        for _, row in base.iterrows():
            cell = {
                "k": int(k),
                "user_tier": row["user_tier"],
                "item_tier": row["item_tier"],
                "n_users": int(row["n_users"]),
                "n_relevant": int(row["n_relevant"]),
            }
            for name, agg in aggregated.items():
                match = agg[
                    (agg["user_tier"] == row["user_tier"])
                    & (agg["item_tier"] == row["item_tier"])
                ]
                if len(match):
                    m = match.iloc[0]
                    cell[name] = {
                        "recall": float(m["recall"]),
                        "ci_low": float(m["ci_low"]),
                        "ci_high": float(m["ci_high"]),
                    }
            cells.append(cell)

    report_meta = {
        "k_list": [int(k) for k in k_list],
        "tier_bounds": list(TIER_BOUNDS),
        "tier_labels": list(TIER_LABELS) + [UNSEEN],
        "n_users_evaluated": int(len(users)),
        "corpus_size": int(len(corpus)),
        "train_interactions": int(len(train_interactions)),
        "test_pairs": int(len(test[["user_id", "item_id"]].drop_duplicates())),
        "notes": [
            "Candidate corpus = unique test items (same as generate_predictions), not the full catalogue.",
            "Items already seen by the user in training are never recommended (all methods).",
            "Popularity baseline = training interaction counts; random baseline = exact expectation.",
            "Recall averaged over users of the cell; 95 % CI by bootstrap over users.",
        ],
    }
    report_meta.update(meta or {})
    return {
        "meta": report_meta,
        "tiers": {
            "user": tier_stats(user_counts, user_tiers),
            "item": tier_stats(item_counts, item_tiers),
        },
        "cells": cells,
    }
