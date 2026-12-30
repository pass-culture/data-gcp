"""Report tables and stats: retrieval, ties, largest groups, linked_at timeline (docs/design/observability.md)."""

import datetime

import numpy as np
import pandas as pd

QUANTILES = [0.5, 0.9, 0.99, 1.0]


def _quantiles(values: pd.Series) -> dict[str, float]:
    if values.empty:
        return {}
    return {str(q): float(v) for q, v in values.quantile(QUANTILES).items()}


def retrieval_stats(pairs: pd.DataFrame, self_targets: bool) -> dict:
    """Stats of a workflow's ANN pairs (retrieve output: item_id_candidate, item_id_synchro, _distance).

    Args:
        pairs (pd.DataFrame): The retrieved pairs.
        self_targets (bool): True when the targets are the candidates themselves (targets.type self): then the
            share of candidates whose only neighbour is themselves is meaningful.

    >>> pairs = pd.DataFrame({"item_id_candidate": ["a", "a", "b"], "item_id_synchro": ["a", "c", "b"],
    ...                       "_distance": [0.0, 0.05, 0.0]})
    >>> stats = retrieval_stats(pairs, self_targets=True)
    >>> stats["pairs"], stats["candidates_with_pairs"], stats["share_only_self"]
    (3, 2, 0.5)
    """
    per_candidate = pairs.groupby("item_id_candidate").size()
    counts, edges = np.histogram(
        pairs["_distance"].clip(0, 0.1), bins=20, range=(0, 0.1)
    )
    stats = {
        "pairs": int(len(pairs)),
        "candidates_with_pairs": int(len(per_candidate)),
        "pairs_per_candidate": _quantiles(per_candidate),
        "distance_histogram": {
            "edges": [round(float(e), 4) for e in edges],
            "counts": [int(c) for c in counts],
        },
    }
    if self_targets:
        others = pairs[pairs.item_id_candidate != pairs.item_id_synchro]
        with_others = others.item_id_candidate.nunique()
        stats["share_only_self"] = round(
            1 - with_others / max(len(per_candidate), 1), 4
        )
    return stats


def target_ties(
    matches: pd.DataFrame, score_column: str, name_column: str, sample_size: int = 100
) -> tuple[dict, pd.DataFrame]:
    """Share of matched candidates tied between several targets, and a sample of ties with their names.

    Args:
        matches (pd.DataFrame): A workflow's matches (best-score pairs, several rows on a tie): item_id_candidate,
            item_id_synchro, <name_column>_candidate, <name_column>_synchro and score_column.
        score_column (str): WorkflowTraits.score_column.
        name_column (str): The level's name column (first label column).
        sample_size (int): Ties in the sample.

    >>> matches = pd.DataFrame({"item_id_candidate": ["o1", "o1", "o2"], "item_id_synchro": ["p1", "p2", "p3"],
    ...     "offer_name_candidate": ["x", "x", "y"], "offer_name_synchro": ["x", "x", "y"],
    ...     "oeuvre_score": [1.0, 1.0, 1.0]})
    >>> summary, sample = target_ties(matches, "oeuvre_score", "offer_name")
    >>> summary["tied_candidates"], summary["tie_share"], sample["tied_targets"].tolist()
    (1, 0.5, [2])
    """
    per_candidate = matches.groupby("item_id_candidate").item_id_synchro.nunique()
    tied = per_candidate[per_candidate > 1]
    summary = {
        "candidates": int(len(per_candidate)),
        "tied_candidates": int(len(tied)),
        "tie_share": round(float(len(tied) / max(len(per_candidate), 1)), 4),
        "tied_targets_per_candidate": _quantiles(tied),
    }
    sampled = tied.sample(min(sample_size, len(tied)), random_state=0).index
    sample = (
        matches[matches.item_id_candidate.isin(sampled)]
        .groupby("item_id_candidate")
        .agg(
            name=(f"{name_column}_candidate", "first"),
            score=(score_column, "first"),
            tied_targets=("item_id_synchro", "nunique"),
            target_names=(
                f"{name_column}_synchro",
                lambda s: " | ".join(s.astype(str).unique()[:4]),
            ),
        )
        .reset_index()
    )
    return summary, sample


def largest_groups(
    frame: pd.DataFrame,
    workflow: str,
    label_columns: tuple[str, ...],
    group_column: str,
    top: int = 50,
) -> pd.DataFrame:
    """The `top` largest groups `workflow` produced: size, then up to 5 example values of each label column.

    >>> frame = pd.DataFrame({"group_out": ["c1", "c1", "c2"], "workflow_out": ["w"] * 3,
    ...     "member_id": ["1", "2", "3"], "offer_name": ["a", "b", "c"]})
    >>> largest_groups(frame, "w", ("offer_name",), "item_id").to_numpy().tolist()
    [['c1', 2, 'a | b'], ['c2', 1, 'c']]
    """
    linked = frame[frame.workflow_out == workflow]
    examples = {
        column: (column, lambda s: " | ".join(s.dropna().astype(str).unique()[:5]))
        for column in label_columns
    }
    return (
        linked.groupby("group_out")
        .agg(size=("member_id", "size"), **examples)
        .sort_values("size", ascending=False)
        .head(top)
        .rename_axis(group_column)
        .reset_index()
    )


def linked_at_timeline(
    frame: pd.DataFrame, workflows: list[str], run_date: datetime.date
) -> list[dict]:
    """Links of this run by the date the member was first linked to its group, as build_mapping.sql sets it.

    linked_at carries over when the member keeps its group (group_out = group_in and a previous linked_at
    exists), and is the run date otherwise. Preserved links are not candidates: they are not counted.

    >>> frame = pd.DataFrame({"group_in": ["p1", "p1", "offer-3"], "group_out": ["p1", "p2", "c3"],
    ...     "workflow_out": ["product", "product", "offer_cluster"],
    ...     "previous_linked_at": [datetime.date(2026, 12, 2), datetime.date(2026, 12, 2), None]})
    >>> linked_at_timeline(frame, ["product", "offer_cluster"], datetime.date(2026, 12, 30))
    [{'linked_at': '2026-12-02', 'workflow': 'product', 'members': 1}, {'linked_at': '2026-12-30', 'workflow': 'offer_cluster', 'members': 1}, {'linked_at': '2026-12-30', 'workflow': 'product', 'members': 1}]
    """
    linked = frame[frame.workflow_out.isin(workflows)]
    kept = (linked.group_out == linked.group_in) & linked.previous_linked_at.notna()
    linked_at = linked.previous_linked_at.where(kept, run_date)
    timeline = (
        linked.assign(linked_at=pd.to_datetime(linked_at).dt.strftime("%Y-%m-%d"))
        .groupby(["linked_at", "workflow_out"])
        .size()
        .rename("members")
        .reset_index()
    )
    return [
        {
            "linked_at": row.linked_at,
            "workflow": row.workflow_out,
            "members": int(row.members),
        }
        for row in timeline.itertuples(index=False)
    ]
