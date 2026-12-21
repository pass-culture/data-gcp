import os

import mlflow
import pandas as pd
import typer
from loguru import logger

from constants import MATCHING_FEATURES
from src.evaluation.identifier_reference import (
    build_product_reference,
    classify_product_reference,
    cluster_reference_metrics,
    disagreement_sample,
    product_reference_by_subcategory,
    product_reference_metrics,
)
from utils.common import read_parquet_files_from_gcs_directory
from utils.mlflow_tools import start_linkage_run

app = typer.Typer()

OUTPUT_DIR = os.path.join("plots", "identifier_reference")
IDENTIFIER_COLUMNS = ["offer_id", "item_id", "identifier", "link_method"]
CANDIDATE_COLUMNS = [
    "item_id",
    "offer_subcategory_id",
    "offer_name",
    "oeuvre",
    "edition",
]
LINK_COLUMNS = ["item_id_candidate", "item_id_synchro"]


def _read(path: str, columns: list[str]) -> pd.DataFrame:
    """Read a GCS parquet folder; an empty or missing folder gives no rows."""
    try:
        return read_parquet_files_from_gcs_directory(path, columns=columns)
    except ValueError:
        logger.warning(f"No parquet file under {path}")
        return pd.DataFrame(columns=columns)


@app.command()
def main(
    identifier_links_path: str = typer.Option(..., help="Exported linked_identifier"),
    product_candidates_path: str = typer.Option(..., help="Product candidates ready"),
    product_sources_path: str = typer.Option(..., help="Product sources ready"),
    product_retrieved_path: str = typer.Option(
        ..., help="Product vector-search output"
    ),
    product_links_path: str = typer.Option(..., help="Product workflow links"),
    offer_candidates_path: str = typer.Option(..., help="Offer candidates ready"),
    offer_clusters_path: str = typer.Option(..., help="Offer workflow links with ids"),
) -> None:
    """
    Evaluate the ML linkage of this run against its identifier links.

    Logs to the run's MLflow run: recall, precision and outcome shares of the
    product workflow (for field and description identifiers), the pair recall of
    the offer clustering, and CSVs per subcategory plus a sample of disagreements.
    Logs `ref_evaluated = 0` and stops when there is no identifier link.
    """
    identifier_links = _read(identifier_links_path, IDENTIFIER_COLUMNS)
    if identifier_links.empty:
        logger.info("No identifier link in this run: nothing to evaluate.")
        with start_linkage_run():
            mlflow.log_metric("ref_evaluated", 0)
        return

    candidates = _read(product_candidates_path, CANDIDATE_COLUMNS)
    sources = _read(
        product_sources_path, ["item_id", "offer_name", "oeuvre", "edition"]
    )
    retrieved = _read(product_retrieved_path, LINK_COLUMNS)
    ml_links = _read(product_links_path, LINK_COLUMNS)
    threshold = MATCHING_FEATURES["product"]["oeuvre"]["threshold"]

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    metrics: dict[str, float] = {"ref_evaluated": 1}
    for source in ("field", "description"):
        reference = build_product_reference(identifier_links, f"identifier_{source}")
        classified = classify_product_reference(
            reference, candidates, sources, retrieved, ml_links, threshold
        )
        metrics.update(
            product_reference_metrics(classified, reference, f"ref_{source}_product")
        )
        product_reference_by_subcategory(classified).to_csv(
            os.path.join(OUTPUT_DIR, f"product_{source}_by_subcategory.csv"),
            index=False,
        )
        disagreement_sample(classified).to_csv(
            os.path.join(OUTPUT_DIR, f"product_{source}_disagreements_sample.csv"),
            index=False,
        )

    metrics.update(
        cluster_reference_metrics(
            identifier_links,
            _read(offer_candidates_path, ["item_id"]),
            _read(offer_clusters_path, ["item_id_candidate", "new_item_id"]),
        )
    )
    logger.info(f"Identifier reference metrics: {metrics}")

    with start_linkage_run():
        mlflow.log_metrics(metrics)
        mlflow.log_artifact(OUTPUT_DIR, artifact_path="identifier_reference")


if __name__ == "__main__":
    app()
