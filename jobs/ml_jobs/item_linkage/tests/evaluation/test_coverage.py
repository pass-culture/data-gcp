import pandas as pd
import pytest

from src.evaluation.coverage import (
    compute_matching_metrics,
    compute_subcategory_metrics,
    flag_matched_candidates,
)


@pytest.fixture()
def candidates():
    return pd.DataFrame(
        {
            "item_id_candidate": ["offer-1", "offer-2", "offer-3", "offer-4"],
            "offer_subcategory_id_candidate": ["LIVRE", "LIVRE", "CD", "CD"],
            "booking_count": [10, 0, 30, None],
        }
    )


@pytest.fixture()
def linked():
    # offer-1 tied between two products, offer-3 linked once.
    return pd.DataFrame(
        {
            "item_id_candidate": ["offer-1", "offer-1", "offer-3"],
            "item_id_synchro": ["product-a", "product-b", "product-c"],
        }
    )


class TestFlagMatchedCandidates:
    def test_one_row_per_candidate_with_match_count(self, candidates, linked):
        flagged = flag_matched_candidates(candidates, linked)

        assert flagged["item_id_candidate"].tolist() == [
            "offer-1",
            "offer-2",
            "offer-3",
            "offer-4",
        ]
        assert flagged["match_count"].tolist() == [2, 0, 1, 0]
        assert flagged["is_matched"].tolist() == [True, False, True, False]

    def test_duplicate_candidates_are_counted_once(self, candidates, linked):
        doubled = pd.concat([candidates, candidates], ignore_index=True)

        flagged = flag_matched_candidates(doubled, linked)

        assert len(flagged) == 4


class TestComputeMatchingMetrics:
    def test_coverage_ties_and_bookings(self, candidates, linked):
        metrics = compute_matching_metrics(flag_matched_candidates(candidates, linked))

        assert metrics["candidates_count"] == 4
        assert metrics["matched_offers_count"] == 2
        assert metrics["coverage_rate"] == pytest.approx(0.5)
        # 1 tied offer among 2 matched offers
        assert metrics["tied_offers_rate"] == pytest.approx(0.5)
        # (10 + 30) matched bookings over 40, the tie does not count offer-1 twice
        assert metrics["booking_coverage_rate"] == pytest.approx(1.0)

    def test_no_match_gives_zero_rates(self, candidates):
        empty = pd.DataFrame({"item_id_candidate": pd.Series(dtype=str)})

        metrics = compute_matching_metrics(flag_matched_candidates(candidates, empty))

        assert metrics["coverage_rate"] == 0.0
        assert metrics["tied_offers_rate"] == 0.0
        assert metrics["booking_coverage_rate"] == 0.0

    def test_without_bookings_column(self, candidates, linked):
        flagged = flag_matched_candidates(
            candidates.drop(columns="booking_count"), linked
        )

        assert "booking_coverage_rate" not in compute_matching_metrics(flagged)


class TestComputeSubcategoryMetrics:
    def test_metrics_per_subcategory(self, candidates, linked):
        table = compute_subcategory_metrics(
            flag_matched_candidates(candidates, linked)
        ).set_index("offer_subcategory_id_candidate")

        assert table.loc["LIVRE", "candidates_count"] == 2
        assert table.loc["LIVRE", "matched_offers_count"] == 1
        assert table.loc["LIVRE", "tied_offers_count"] == 1
        assert table.loc["LIVRE", "coverage_rate"] == pytest.approx(0.5)
        assert table.loc["LIVRE", "tied_offers_rate"] == pytest.approx(1.0)
        assert table.loc["LIVRE", "booking_coverage_rate"] == pytest.approx(1.0)
        assert table.loc["CD", "coverage_rate"] == pytest.approx(0.5)
        assert table.loc["CD", "tied_offers_rate"] == pytest.approx(0.0)
        assert table.loc["CD", "booking_coverage_rate"] == pytest.approx(1.0)
