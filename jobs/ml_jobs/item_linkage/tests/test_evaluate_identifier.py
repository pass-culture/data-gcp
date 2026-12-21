from contextlib import nullcontext
from unittest.mock import MagicMock

import pandas as pd

import evaluate_identifier

PATHS = {
    "identifier_links_path": "identifier",
    "product_candidates_path": "candidates",
    "product_sources_path": "sources",
    "product_retrieved_path": "retrieved",
    "product_links_path": "links",
    "offer_candidates_path": "offer_candidates",
    "offer_clusters_path": "clusters",
}


def _patch(monkeypatch, tables, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        evaluate_identifier,
        "_read",
        lambda path, columns: tables.get(path, pd.DataFrame(columns=columns)),
    )
    monkeypatch.setattr(evaluate_identifier, "start_linkage_run", nullcontext)
    mlflow = MagicMock()
    monkeypatch.setattr(evaluate_identifier, "mlflow", mlflow)
    return mlflow


def test_no_identifier_link_logs_not_evaluated(monkeypatch, tmp_path):
    mlflow = _patch(monkeypatch, {}, tmp_path)

    evaluate_identifier.main(**PATHS)

    mlflow.log_metric.assert_called_once_with("ref_evaluated", 0)
    mlflow.log_metrics.assert_not_called()


def test_logs_metrics_and_writes_tables(monkeypatch, tmp_path):
    tables = {
        "identifier": pd.DataFrame(
            {
                "offer_id": ["1", "2"],
                "item_id": ["product-a", "ean-123"],
                "identifier": ["111", "123"],
                "link_method": ["identifier_field", "ean_group"],
            }
        ),
        "candidates": pd.DataFrame(
            {
                "item_id": ["offer-1"],
                "offer_subcategory_id": ["LIVRE_PAPIER"],
                "offer_name": ["Naruto"],
                "oeuvre": ["naruto"],
                "edition": pd.array([None], dtype="Int64"),
            }
        ),
        "sources": pd.DataFrame(
            {
                "item_id": ["product-a"],
                "offer_name": ["Naruto"],
                "oeuvre": ["naruto"],
                "edition": pd.array([None], dtype="Int64"),
            }
        ),
        "retrieved": pd.DataFrame(
            {"item_id_candidate": ["offer-1"], "item_id_synchro": ["product-a"]}
        ),
        "links": pd.DataFrame(
            {"item_id_candidate": ["offer-1"], "item_id_synchro": ["product-a"]}
        ),
    }
    mlflow = _patch(monkeypatch, tables, tmp_path)

    evaluate_identifier.main(**PATHS)

    metrics = mlflow.log_metrics.call_args.args[0]
    assert metrics["ref_evaluated"] == 1
    assert metrics["ref_field_product_recall"] == 1.0
    assert metrics["ref_description_product_pairs_count"] == 0
    assert metrics["ref_cluster_pairs_count"] == 0
    written = sorted(
        p.name for p in (tmp_path / evaluate_identifier.OUTPUT_DIR).iterdir()
    )
    assert written == [
        "product_description_by_subcategory.csv",
        "product_description_disagreements_sample.csv",
        "product_field_by_subcategory.csv",
        "product_field_disagreements_sample.csv",
    ]
