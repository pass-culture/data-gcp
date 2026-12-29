import pandas as pd
import pytest

from src.candidates.offers import select_offers
from src.config import excluded_subcategories, load_workflow_config
from src.targets.products import select_products

PRODUCT = load_workflow_config("product")
OFFER_CLUSTER = load_workflow_config("offer_cluster")
SYNCHRO = PRODUCT.candidates.subcategories


def _sample_data():
    return pd.DataFrame(
        {
            "item_id": ["a", "b", "c", "d"],
            "offer_subcategory_id": [
                SYNCHRO[0],
                SYNCHRO[1],
                "SPECTACLE_REPRESENTATION",
                "CONCERT",
            ],
        }
    )


def _select(config, data, unmatched=None):
    return select_offers(
        data,
        config.candidates.subcategories,
        excluded_subcategories(config),
        unmatched,
    )


class TestSelectOffers:
    def test_product_keeps_only_synchro_subcategories(self):
        assert _select(PRODUCT, _sample_data())["item_id"].tolist() == ["a", "b"]

    def test_offer_cluster_keeps_non_synchro_subcategories(self):
        assert _select(OFFER_CLUSTER, _sample_data())["item_id"].tolist() == ["c", "d"]

    def test_offer_cluster_appends_unmatched_candidates(self):
        unmatched = pd.DataFrame({"item_id": ["a"]})
        result = _select(OFFER_CLUSTER, _sample_data(), unmatched)
        assert sorted(result["item_id"].tolist()) == ["a", "c", "d"]

    def test_offer_cluster_excludes_the_product_subcategories(self):
        assert excluded_subcategories(OFFER_CLUSTER) == SYNCHRO

    def test_missing_column_fails(self):
        with pytest.raises(ValueError, match="offer_subcategory_id"):
            select_offers(pd.DataFrame({"item_id": ["a"]}), SYNCHRO, [])


class TestSelectProducts:
    def test_keeps_the_target_subcategories(self):
        sources = _sample_data().assign(item_id=lambda df: "product-" + df["item_id"])
        result = select_products(sources, PRODUCT.targets.subcategories)
        assert result["item_id"].tolist() == ["product-a", "product-b"]
