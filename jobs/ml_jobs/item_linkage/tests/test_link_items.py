import pandas as pd

from src.config import load_workflow_config, workflow_names
from src.identity.ids import resolve_product_ties
from src.matching.link import (
    _chunkify,
    extract_unmatched_elements,
    get_links,
    postprocess_matching,
    setup_matching,
)

PRODUCT_MATCHING = load_workflow_config("product").matching
PRODUCT_THRESHOLDS = {
    name: feature.threshold for name, feature in PRODUCT_MATCHING.features.items()
}


class TestSetupMatching:
    def test_builds_one_comparator_per_feature(self):
        comparator = setup_matching(PRODUCT_MATCHING.features)
        assert len(comparator.features) == len(PRODUCT_MATCHING.features)

    def test_supports_every_workflow(self):
        for name in workflow_names():
            features = load_workflow_config(name).matching.features
            assert len(setup_matching(features).features) == len(features)


class TestGetLinks:
    def test_returns_only_pairs_above_threshold(self):
        comparator = setup_matching(PRODUCT_MATCHING.features)
        left = pd.DataFrame({"oeuvre": ["naruto", "bleach"]})
        right = pd.DataFrame({"oeuvre": ["naruto", "onepiece"]})
        candidate_links = pd.MultiIndex.from_tuples(
            [(0, 0), (1, 1), (0, 1)], names=["level_0", "level_1"]
        )

        result = get_links(
            candidate_links, comparator, PRODUCT_THRESHOLDS, 1, left, right
        )

        assert result[["index_1", "index_2"]].values.tolist() == [[0, 0]]

    def test_renames_columns(self):
        comparator = setup_matching(PRODUCT_MATCHING.features)
        left = pd.DataFrame({"oeuvre": ["naruto"]})
        right = pd.DataFrame({"oeuvre": ["naruto"]})
        candidate_links = pd.MultiIndex.from_tuples(
            [(0, 0)], names=["level_0", "level_1"]
        )

        result = get_links(
            candidate_links, comparator, PRODUCT_THRESHOLDS, 1, left, right
        )

        assert set(result.columns) == {"index_1", "index_2", "oeuvre_score"}


class TestChunkify:
    def test_splits_into_balanced_chunks(self):
        assert _chunkify([1, 2, 3, 4, 5], 2) == [[1, 3, 5], [2, 4]]

    def test_chunk_sizes_are_balanced(self):
        chunks = _chunkify(list(range(10)), 3)
        assert [len(c) for c in chunks] == [4, 3, 3]

    def test_more_chunks_than_elements_yields_empty_chunks(self):
        assert _chunkify([1, 2], 3) == [[1], [2], []]


class TestPostprocessMatching:
    def _run(self, matches):
        # editions are all-NA so the edition veto is a no-op for these tests.
        candidates = pd.DataFrame(
            {
                "item_id_candidate": ["cand0", "cand1"],
                "edition": pd.array([pd.NA, pd.NA], dtype="Int64"),
            }
        )
        sources = pd.DataFrame(
            {
                "item_id_synchro": ["syn0", "syn1"],
                "edition": pd.array([pd.NA, pd.NA], dtype="Int64"),
            }
        )
        return postprocess_matching(matches, candidates, sources, "oeuvre")

    def test_maps_indices_back_to_item_ids(self):
        matches = pd.DataFrame({"index_1": [0], "index_2": [0], "oeuvre_score": [1]})
        final, _ = self._run(matches)
        row = final.iloc[0]
        assert row["item_id_candidate"] == "cand0"
        assert row["item_id_synchro"] == "syn0"

    def test_keeps_only_max_score_per_candidate(self):
        matches = pd.DataFrame(
            {
                "index_1": [0, 0],
                "index_2": [0, 1],
                "oeuvre_score": [1, 0],
            }
        )
        final, _ = self._run(matches)
        assert final["oeuvre_score"].tolist() == [1]
        assert final["item_id_synchro"].tolist() == ["syn0"]

    def test_counts_candidates_with_multiple_matches(self):
        matches = pd.DataFrame(
            {
                "index_1": [0, 0, 1],
                "index_2": [0, 1, 0],
                "oeuvre_score": [1, 1, 1],
            }
        )
        final, num_duplicate_matches = self._run(matches)
        # cand0 is matched to both syn0 and syn1 -> one duplicated candidate.
        assert num_duplicate_matches == 1
        assert len(final) == 3

    def test_drops_duplicate_synchro_candidate_pairs(self):
        matches = pd.DataFrame(
            {
                "index_1": [0, 0],
                "index_2": [0, 0],
                "oeuvre_score": [1, 1],
            }
        )
        final, _ = self._run(matches)
        assert len(final) == 1


class TestPostprocessMatchingEditionVeto:
    """The edition guard drops pairs whose editions are both present and differ."""

    def _run(self, matches, cand_editions, src_editions):
        candidates = pd.DataFrame(
            {
                "item_id_candidate": ["cand0", "cand1"],
                "edition": pd.array(cand_editions, dtype="Int64"),
            }
        )
        sources = pd.DataFrame(
            {
                "item_id_synchro": ["syn0", "syn1"],
                "edition": pd.array(src_editions, dtype="Int64"),
            }
        )
        return postprocess_matching(matches, candidates, sources, "oeuvre")

    def test_drops_pair_with_conflicting_editions(self):
        matches = pd.DataFrame({"index_1": [0], "index_2": [0], "oeuvre_score": [1]})
        final, _ = self._run(matches, cand_editions=[3, pd.NA], src_editions=[5, pd.NA])
        assert final.empty

    def test_keeps_pair_when_one_edition_is_missing(self):
        matches = pd.DataFrame({"index_1": [1], "index_2": [1], "oeuvre_score": [1]})
        final, _ = self._run(matches, cand_editions=[3, pd.NA], src_editions=[5, 3])
        assert final["item_id_candidate"].tolist() == ["cand1"]

    def test_keeps_pair_with_equal_editions(self):
        matches = pd.DataFrame({"index_1": [0], "index_2": [0], "oeuvre_score": [1]})
        final, _ = self._run(matches, cand_editions=[3, pd.NA], src_editions=[3, pd.NA])
        assert final["item_id_candidate"].tolist() == ["cand0"]


class TestExtractUnmatchedElements:
    def test_returns_candidates_without_a_match(self):
        candidates = pd.DataFrame({"item_id": ["a", "b", "c"]})
        output = pd.DataFrame({"item_id_candidate": ["a"]})

        unmatched = extract_unmatched_elements(candidates, output)

        assert sorted(unmatched["item_id"].tolist()) == ["b", "c"]

    def test_empty_when_all_matched(self):
        candidates = pd.DataFrame({"item_id": ["a", "b"]})
        output = pd.DataFrame({"item_id_candidate": ["a", "b"]})

        unmatched = extract_unmatched_elements(candidates, output)

        assert unmatched.empty


class TestResolveProductTies:
    @staticmethod
    def _run(pairs, previous, keep_previous_link=True):
        linkage = pd.DataFrame(pairs, columns=["item_id_candidate", "item_id_synchro"])
        previous_item_ids = pd.DataFrame(
            list(previous.items()), columns=["item_id", "previous_item_id"]
        )
        result = resolve_product_ties(linkage, previous_item_ids, keep_previous_link)
        return result.set_index("item_id_candidate")

    def test_single_match_is_kept_without_tie(self):
        result = self._run([("offer-1", "product-5")], {"offer-1": "offer-1"})
        assert result.loc["offer-1", "item_id_synchro"] == "product-5"
        assert not result.loc["offer-1", "has_product_tie"]

    def test_tie_keeps_oldest_product_compared_numerically(self):
        result = self._run(
            [("offer-1", "product-99"), ("offer-1", "product-100")],
            {"offer-1": "offer-1"},
        )
        assert result.loc["offer-1", "item_id_synchro"] == "product-99"
        assert result.loc["offer-1", "has_product_tie"]

    def test_tie_keeps_previous_item_id(self):
        result = self._run(
            [("offer-1", "product-99"), ("offer-1", "product-100")],
            {"offer-1": "product-100"},
        )
        assert result.loc["offer-1", "item_id_synchro"] == "product-100"
        assert result.loc["offer-1", "has_product_tie"]

    def test_recompute_ignores_previous_item_id(self):
        result = self._run(
            [("offer-1", "product-99"), ("offer-1", "product-100")],
            {"offer-1": "product-100"},
            keep_previous_link=False,
        )
        assert result.loc["offer-1", "item_id_synchro"] == "product-99"

    def test_numeric_product_wins_over_unexpected_ids(self):
        result = self._run(
            [("offer-1", "link-abc"), ("offer-1", "product-7")],
            {"offer-1": "offer-1"},
        )
        assert result.loc["offer-1", "item_id_synchro"] == "product-7"

    def test_one_row_per_candidate_whatever_the_row_order(self):
        pairs = [
            ("offer-2", "product-3"),
            ("offer-1", "product-20"),
            ("offer-2", "product-1"),
            ("offer-1", "product-10"),
        ]
        previous = {"offer-1": "offer-1", "offer-2": "offer-2"}
        result = self._run(pairs, previous)
        reversed_result = self._run(pairs[::-1], previous)
        assert result["item_id_synchro"].to_dict() == {
            "offer-1": "product-10",
            "offer-2": "product-1",
        }
        assert reversed_result["item_id_synchro"].to_dict() == (
            result["item_id_synchro"].to_dict()
        )

    def test_empty_linkage(self):
        result = self._run([], {})
        assert result.empty
        assert "has_product_tie" in result.columns
