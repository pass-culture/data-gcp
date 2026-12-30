import pandas as pd

from src.config import load_workflow_config
from src.retrieval.candidates import build_filter_dict


class TestBuildFilterDict:
    def test_selects_only_requested_keys(self):
        row = pd.Series(
            {"edition": "3", "offer_subcategory_id": "LIVRE_PAPIER", "other": "z"}
        )
        result = build_filter_dict(row, ["edition", "offer_subcategory_id"])
        assert result == {"edition": "3", "offer_subcategory_id": "LIVRE_PAPIER"}

    def test_works_with_the_config_retrieval_filters(self):
        filters = load_workflow_config("product").retrieval.filters
        row = pd.Series({f: f"val_{f}" for f in filters})
        result = build_filter_dict(row, filters)
        assert set(result.keys()) == set(filters)

    def test_empty_filter_list_returns_empty_dict(self):
        row = pd.Series({"edition": "3"})
        assert build_filter_dict(row, []) == {}
