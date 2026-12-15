import numpy as np
import pandas as pd
import pytest

from two_towers_model.utils.tier_evaluation import (
    UNSEEN,
    aggregate_cells,
    assign_tiers,
    evaluate_by_tier,
    hits_from_predictions,
    hits_popularity,
    hits_random,
    per_user_recall,
)


def test_assign_tiers_boundaries():
    counts = pd.Series(np.arange(100, 0, -1), index=[f"i{n}" for n in range(100)])
    tiers = assign_tiers(counts)
    assert tiers["i0"] == "top_1"
    assert (tiers.iloc[1:10] == "1_10").all()
    assert (tiers.iloc[10:50] == "10_50").all()
    assert (tiers.iloc[50:] == "tail_50").all()


def test_assign_tiers_rejects_bad_labels():
    with pytest.raises(ValueError):
        assign_tiers(pd.Series([1]), bounds=(0.5,), labels=("a",))


@pytest.fixture
def toy():
    train = pd.DataFrame(
        {
            "user_id": ["u1", "u1", "u2", "u3", "u3", "u3"],
            "item_id": ["a", "a", "b", "a", "c", "b"],
        }
    )
    test = pd.DataFrame(
        {
            "user_id": ["u1", "u1", "u2", "u2", "u3"],
            "item_id": ["b", "d", "a", "c", "d"],
        }
    )
    corpus = ["a", "b", "c", "d"]
    return train, test, corpus


def _popularity_brute_force(train, test, corpus, users, k):
    counts = train.groupby("item_id").size().reindex(corpus).fillna(0)
    ranked = list(counts.sort_values(ascending=False, kind="mergesort").index)
    seen = train.groupby("user_id")["item_id"].apply(set).to_dict()
    hits = []
    for u, i in (
        test[test.user_id.isin(users)][["user_id", "item_id"]]
        .drop_duplicates()
        .itertuples(index=False)
    ):
        top = [x for x in ranked if x not in seen.get(u, set())][:k]
        hits.append(float(i in top))
    return hits


@pytest.mark.parametrize("k", [1, 2, 3])
def test_hits_popularity_matches_brute_force(toy, k):
    train, test, corpus = toy
    users = ["u1", "u2", "u3"]
    got = hits_popularity(test, train, corpus, users, k)["hit"].tolist()
    assert got == _popularity_brute_force(train, test, corpus, users, k)


def test_hits_random_is_exact_expectation(toy):
    train, test, corpus = toy
    out = hits_random(test, train, corpus, ["u1", "u2", "u3"], k=1).set_index(
        ["user_id", "item_id"]
    )["hit"]
    # u1 has seen {a}: 3 unseen corpus items -> 1/3
    assert out[("u1", "b")] == pytest.approx(1 / 3)
    # u3 has seen {a, b, c}: only d left -> certain hit
    assert out[("u3", "d")] == pytest.approx(1.0)


def test_hits_from_predictions_top_k_by_score():
    test = pd.DataFrame({"user_id": ["u1", "u1"], "item_id": ["x", "y"]})
    preds = pd.DataFrame(
        {
            "user_id": ["u1", "u1", "u1"],
            "item_id": ["z", "x", "y"],
            "score": [0.9, 0.8, 0.1],
        }
    )
    out = hits_from_predictions(test, preds, k=2).set_index("item_id")["hit"]
    assert out["x"] == 1.0 and out["y"] == 0.0


def test_per_user_recall_and_unseen_tier(toy):
    _, test, _ = toy
    hits = test.assign(hit=[1.0, 0.0, 1.0, 1.0, 0.0])
    user_tiers = pd.Series({"u1": "top_1", "u2": "1_10", "u3": "tail_50"})
    item_tiers = pd.Series({"a": "top_1", "b": "1_10", "c": "tail_50"})
    out = per_user_recall(hits, user_tiers, item_tiers)
    d_rows = out[out.item_tier == UNSEEN]
    assert set(d_rows.user_id) == {"u1", "u3"}
    assert (d_rows.recall == 0).all()


def test_aggregate_cells_ci_contains_mean():
    per_user = pd.DataFrame(
        {
            "user_tier": ["top_1"] * 50,
            "item_tier": ["top_1"] * 50,
            "user_id": [f"u{n}" for n in range(50)],
            "n_relevant": [1] * 50,
            "n_hit": [n % 2 for n in range(50)],
            "recall": [float(n % 2) for n in range(50)],
        }
    )
    cell = aggregate_cells(per_user, n_boot=100).iloc[0]
    assert cell.recall == pytest.approx(0.5)
    assert cell.ci_low <= cell.recall <= cell.ci_high
    assert cell.n_users == 50


def test_evaluate_by_tier_report_shape(toy):
    train, test, _ = toy
    preds = pd.DataFrame(
        {
            "user_id": ["u1", "u1", "u2", "u2", "u3"],
            "item_id": ["b", "d", "c", "d", "d"],
            "score": [0.9, 0.5, 0.7, 0.6, 0.4],
        }
    )
    report = evaluate_by_tier(test, train, preds, k_list=[1, 2], n_boot=10)
    assert report["meta"]["k_list"] == [1, 2]
    assert {"user", "item"} <= set(report["tiers"])
    assert all({"model", "popularity", "random"} <= set(c) for c in report["cells"])
