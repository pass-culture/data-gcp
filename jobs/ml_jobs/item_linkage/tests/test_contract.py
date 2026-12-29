import pandas as pd
import pytest

from src.common.contract import LINK_COLUMNS, build_links
from src.workflows.paths import WorkflowPaths


class TestBuildLinks:
    def test_columns_and_offer_id_without_prefix(self):
        links = build_links(
            pd.Series(["offer-42", "offer-7"]),
            pd.Series(["item_cluster_o7", "item_cluster_o7"]),
            "offer_clustering",
            False,
        )
        assert links.columns.tolist() == LINK_COLUMNS
        assert links["offer_id"].tolist() == ["42", "7"]
        assert links["has_product_tie"].tolist() == [False, False]

    def test_keeps_has_product_tie(self):
        links = build_links(
            pd.Series(["offer-1"]),
            pd.Series(["product-5"]),
            "product_linkage",
            pd.Series([True]),
        )
        assert links["has_product_tie"].tolist() == [True]

    def test_offer_with_two_links_fails(self):
        with pytest.raises(ValueError, match="more than one link"):
            build_links(
                pd.Series(["offer-1", "offer-1"]),
                pd.Series(["product-5", "product-6"]),
                "product_linkage",
                False,
            )

    def test_null_item_id_fails(self):
        with pytest.raises(ValueError, match="null"):
            build_links(
                pd.Series(["offer-1"]), pd.Series([None]), "product_linkage", False
            )


class TestWorkflowPaths:
    def test_layout(self):
        paths = WorkflowPaths(
            run_path="gs://bucket/linkage_item_dev/linkage_1/", workflow="product"
        )
        assert (
            paths.candidates_clean
            == "gs://bucket/linkage_item_dev/linkage_1/candidates_clean"
        )
        assert paths.links == "gs://bucket/linkage_item_dev/linkage_1/product/links"
        assert paths.unmatched_of("product") == paths.unmatched
