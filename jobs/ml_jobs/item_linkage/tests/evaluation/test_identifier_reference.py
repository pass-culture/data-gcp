import pandas as pd
import pytest

from src.evaluation.identifier_reference import (
    OUTCOMES,
    build_product_reference,
    classify_product_reference,
    cluster_reference_metrics,
    disagreement_sample,
    product_reference_by_subcategory,
    product_reference_metrics,
)

THRESHOLD = 0.90


@pytest.fixture()
def identifier_links():
    rows = [
        ("1", "product-a", "identifier_field"),  # hit
        ("2", "product-z", "identifier_field"),  # not_in_sources
        ("3", "product-b", "identifier_field"),  # not_retrieved
        ("4", "product-c", "identifier_field"),  # edition_conflict
        ("5", "product-b", "identifier_field"),  # below_threshold
        ("6", "product-d", "identifier_field"),  # other_product
        ("7", "product-d", "identifier_field"),  # unexplained
        ("8", "product-a", "identifier_field"),  # not a product candidate
        ("9", "product-a", "identifier_description"),
        ("10", "ean-9782070612758", "ean_group"),
    ]
    return pd.DataFrame(
        [(o, i, i.split("-")[1], m) for o, i, m in rows],
        columns=["offer_id", "item_id", "identifier", "link_method"],
    )


@pytest.fixture()
def candidates():
    return pd.DataFrame(
        {
            "item_id": [f"offer-{i}" for i in range(1, 8)] + ["offer-9"],
            "offer_subcategory_id": ["LIVRE_PAPIER"] * 4 + ["CD"] * 4,
            "offer_name": ["n"] * 8,
            "oeuvre": [
                "naruto",
                "x",
                "bleach",
                "one piece",
                "totally different title",
                "dragon ball",
                "dragon ball",
                "naruto",
            ],
            "edition": pd.array([1, None, None, 3, None, None, None, 1], dtype="Int64"),
        }
    )


@pytest.fixture()
def sources():
    return pd.DataFrame(
        {
            "item_id": ["product-a", "product-b", "product-c", "product-d"],
            "offer_name": ["Naruto", "Bleach", "One Piece", "Dragon Ball"],
            "oeuvre": ["naruto", "bleach", "one piece", "dragon ball"],
            "edition": pd.array([1, None, 2, None], dtype="Int64"),
        }
    )


@pytest.fixture()
def retrieved():
    pairs = [
        ("offer-1", "product-a"),
        ("offer-4", "product-c"),
        ("offer-5", "product-b"),
        ("offer-6", "product-d"),
        ("offer-6", "product-a"),
        ("offer-7", "product-d"),
        ("offer-9", "product-a"),
    ]
    return pd.DataFrame(pairs, columns=["item_id_candidate", "item_id_synchro"])


@pytest.fixture()
def ml_links():
    pairs = [
        ("offer-1", "product-a"),
        ("offer-6", "product-a"),
        ("offer-9", "product-a"),
    ]
    return pd.DataFrame(pairs, columns=["item_id_candidate", "item_id_synchro"])


@pytest.fixture()
def classified(identifier_links, candidates, sources, retrieved, ml_links):
    reference = build_product_reference(identifier_links, "identifier_field")
    return classify_product_reference(
        reference, candidates, sources, retrieved, ml_links, THRESHOLD
    )


class TestBuildProductReference:
    def test_keeps_product_links_of_one_method(self, identifier_links):
        reference = build_product_reference(identifier_links, "identifier_field")

        assert len(reference) == 8
        assert reference.iloc[0].to_dict() == {
            "item_id_candidate": "offer-1",
            "item_id_reference": "product-a",
        }

    def test_ean_groups_are_not_a_product_reference(self, identifier_links):
        reference = build_product_reference(identifier_links, "ean_group")

        assert reference.empty


class TestClassifyProductReference:
    def test_one_outcome_per_reference_pair(self, classified):
        outcomes = dict(
            zip(classified["item_id_candidate"], classified["outcome"], strict=False)
        )

        assert outcomes == {
            "offer-1": "hit",
            "offer-2": "not_in_sources",
            "offer-3": "not_retrieved",
            "offer-4": "edition_conflict",
            "offer-5": "below_threshold",
            "offer-6": "other_product",
            "offer-7": "unexplained",
        }

    def test_scores_only_pairs_in_reach(self, classified):
        scores = classified.set_index("item_id_candidate")["oeuvre_score"]

        assert scores["offer-1"] == pytest.approx(1.0)
        assert scores["offer-5"] < THRESHOLD
        assert pd.isna(scores["offer-2"])
        assert pd.isna(scores["offer-3"])

    def test_keeps_the_ml_product(self, classified):
        row = classified.set_index("item_id_candidate").loc["offer-6"]

        assert row["item_id_ml"] == "product-a"
        assert bool(row["has_ml_link"])


class TestProductReferenceMetrics:
    def test_recall_precision_and_outcomes(self, classified, identifier_links):
        reference = build_product_reference(identifier_links, "identifier_field")

        metrics = product_reference_metrics(classified, reference, "ref_field_product")

        assert metrics["ref_field_product_pairs_count"] == 7
        assert metrics["ref_field_product_out_of_scope_count"] == 1
        assert metrics["ref_field_product_recall"] == pytest.approx(1 / 7)
        # offer-1 and offer-6 have an ML link, only offer-1 is right
        assert metrics["ref_field_product_precision"] == pytest.approx(0.5)
        assert sum(metrics[f"ref_field_product_{o}_pct"] for o in OUTCOMES) == (
            pytest.approx(100.0)
        )

    def test_empty_reference_gives_zeros(
        self, candidates, sources, retrieved, ml_links
    ):
        empty = pd.DataFrame(columns=["item_id_candidate", "item_id_reference"])
        classified = classify_product_reference(
            empty, candidates, sources, retrieved, ml_links, THRESHOLD
        )

        metrics = product_reference_metrics(classified, empty, "ref_field_product")

        assert metrics["ref_field_product_pairs_count"] == 0
        assert metrics["ref_field_product_recall"] == 0.0
        assert metrics["ref_field_product_precision"] == 0.0


class TestBySubcategoryAndSample:
    def test_table_per_subcategory(self, classified):
        table = product_reference_by_subcategory(classified).set_index(
            "offer_subcategory_id"
        )

        assert table.loc["LIVRE_PAPIER", "pairs_count"] == 4
        assert table.loc["LIVRE_PAPIER", "hit"] == 1
        assert table.loc["LIVRE_PAPIER", "recall"] == pytest.approx(0.25)
        assert table.loc["CD", "precision"] == pytest.approx(0.0)

    def test_sample_holds_disagreements_only(self, classified):
        sample = disagreement_sample(classified)

        assert set(sample["outcome"]) == {"other_product", "below_threshold"}
        assert disagreement_sample(classified).equals(sample)


class TestClusterReferenceMetrics:
    def test_pair_recall_and_mixed_clusters(self):
        identifier_links = pd.DataFrame(
            {
                "offer_id": ["10", "11", "12", "13", "14", "99"],
                "identifier": ["X", "X", "X", "Y", "Y", "X"],
            }
        )
        offer_candidates = pd.DataFrame(
            {"item_id": [f"offer-{i}" for i in (10, 11, 12, 13, 14)]}
        )
        clusters = pd.DataFrame(
            {
                "item_id_candidate": ["offer-10", "offer-11", "offer-12", "offer-13"],
                "new_item_id": ["c1", "c1", "c2", "c2"],
            }
        )

        metrics = cluster_reference_metrics(
            identifier_links, offer_candidates, clusters
        )

        # X: 3 offers -> 3 pairs, Y: 2 offers -> 1 pair; only (10, 11) recovered
        assert metrics["ref_cluster_pairs_count"] == 4
        assert metrics["ref_cluster_pair_recall"] == pytest.approx(0.25)
        # c1 holds X only, c2 mixes X and Y
        assert metrics["ref_cluster_evaluated_clusters_count"] == 2
        assert metrics["ref_cluster_mixed_ean_pct"] == pytest.approx(50.0)
