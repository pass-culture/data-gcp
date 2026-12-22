import pandas as pd

from src.preprocessing.constants import SYNCHRO_SUBCATEGORIES
from src.preprocessing.tables import filter_candidates


def _sample_data():
    return pd.DataFrame(
        {
            "item_id": ["a", "b", "c", "d"],
            "offer_subcategory_id": [
                SYNCHRO_SUBCATEGORIES[0],
                SYNCHRO_SUBCATEGORIES[1],
                "SPECTACLE_REPRESENTATION",
                "CONCERT",
            ],
        }
    )


class TestFilterCandidates:
    def test_product_keeps_only_synchro_subcategories(self):
        result = filter_candidates("product", _sample_data())
        assert result["item_id"].tolist() == ["a", "b"]

    def test_offer_keeps_non_synchro_subcategories(self):
        result = filter_candidates("offer", _sample_data())
        assert result["item_id"].tolist() == ["c", "d"]

    def test_offer_appends_unmatched_candidates(self):
        unmatched = pd.DataFrame({"item_id": ["a"]})
        result = filter_candidates("offer", _sample_data(), unmatched)
        assert sorted(result["item_id"].tolist()) == ["a", "c", "d"]

    def test_unknown_linkage_type_returns_data_unchanged(self):
        data = _sample_data()
        result = filter_candidates("something_else", data)
        assert result["item_id"].tolist() == data["item_id"].tolist()


def _anchored_data():
    data = _sample_data()
    data["is_identifier_anchor"] = [True, False, True, False]
    return data


class TestIdentifierAnchors:
    def test_product_excludes_anchors(self):
        result = filter_candidates("product", _anchored_data())
        assert result["item_id"].tolist() == ["b"]

    def test_offer_includes_anchors_of_every_subcategory(self):
        result = filter_candidates("offer", _anchored_data())
        assert sorted(result["item_id"].tolist()) == ["a", "c", "d"]

    def test_offer_does_not_duplicate_an_anchor_listed_as_unmatched(self):
        unmatched = pd.DataFrame({"item_id": ["a", "b"]})
        result = filter_candidates("offer", _anchored_data(), unmatched)
        assert sorted(result["item_id"].tolist()) == ["a", "b", "c", "d"]

    def test_missing_flag_counts_as_not_anchor(self):
        data = _anchored_data()
        data["is_identifier_anchor"] = [None, None, None, None]
        assert filter_candidates("product", data)["item_id"].tolist() == ["a", "b"]
