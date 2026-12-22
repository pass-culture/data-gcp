import os

import mlflow
import pandas as pd
import typer
from loguru import logger

from src.common.gcs import read_parquet_files_from_gcs_directory
from src.common.mlflow import start_linkage_run
from src.evaluation.constants import EVALUATION_FEATURES
from src.evaluation.coverage import (
    CANDIDATE_ID_COL,
    SUBCATEGORY_COL,
    build_evaluation_paths,
    compute_matching_metrics,
    compute_subcategory_metrics,
    flag_matched_candidates,
    plot_graphs,
    plot_subcat_graphs,
)
from src.evaluation.identifier_reference import evaluate_against_identifiers
from src.matching.constants import MATCHING_FEATURES

app = typer.Typer()

# Local folder of the reference artifacts; logged as `identifier_reference/`.
OUTPUT_DIR = "identifier_reference"
IDENTIFIER_COLUMNS = ["offer_id", "item_id", "identifier", "link_method"]
CANDIDATE_COLUMNS = [
    "item_id",
    "offer_subcategory_id",
    "offer_name",
    "oeuvre",
    "edition",
]
SOURCE_COLUMNS = ["item_id", "offer_name", "oeuvre", "edition"]
LINK_COLUMNS = ["item_id_candidate", "item_id_synchro"]


def _read(path: str, columns: list[str]) -> pd.DataFrame:
    """Read a GCS parquet folder; an empty or missing folder gives no rows."""
    try:
        return read_parquet_files_from_gcs_directory(path, columns=columns)
    except ValueError:
        logger.warning(f"No parquet file under {path}")
        return pd.DataFrame(columns=columns)


@app.command()
def coverage(
    linkage_type: str = typer.Option(default=..., help="Type of linkage to evaluate"),
    input_candidates_path: str = typer.Option(
        default=..., help="Path to linkage candidates"
    ),
    linkage_path: str = typer.Option(default=..., help="Path to linkage output"),
) -> None:
    """
    Coverage of one ML workflow: logs the rates to MLflow, and the plots and the
    per-subcategory table as artifacts.
    """
    candidates_clean = read_parquet_files_from_gcs_directory(
        input_candidates_path, columns=EVALUATION_FEATURES
    ).rename(
        columns={
            "item_id": CANDIDATE_ID_COL,
            "offer_subcategory_id": SUBCATEGORY_COL,
        }
    )
    linkage = read_parquet_files_from_gcs_directory(linkage_path)
    logger.info(f"linkage: {linkage.columns}")
    logger.info(f"candidates_clean: {candidates_clean.columns}")

    flagged = flag_matched_candidates(candidates_clean, linkage)
    metrics = compute_matching_metrics(flagged)
    subcat_metrics = compute_subcategory_metrics(flagged)
    logger.info(f"{linkage_type} evaluation metrics: {metrics}")

    paths = build_evaluation_paths(linkage_type)
    logger.info(f"paths: {paths}")
    plot_graphs(metrics, flagged, output_file=paths["evaluation_plots"])
    plot_subcat_graphs(
        subcat_metrics, output_file=paths["subcategory_evaluation_plots"]
    )
    subcat_metrics.to_csv(paths["subcategory_metrics"], index=False)

    # Counts are logged by `matching link` from the same files: only the rates here.
    with start_linkage_run():
        mlflow.log_metrics(
            {
                f"{linkage_type}_{name}": value
                for name, value in metrics.items()
                if name.endswith("_rate")
            }
        )
        mlflow.log_artifacts(paths["dir"], artifact_path=paths["dir"])


@app.command()
def identifier_reference(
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

    Logs the metrics to the run's MLflow run, and the per-subcategory tables and
    the disagreement samples as artifacts. Logs `ref_evaluated = 0` when the run
    has no identifier link.
    """
    identifier_links = _read(identifier_links_path, IDENTIFIER_COLUMNS)
    if identifier_links.empty:
        logger.info("No identifier link in this run: nothing to evaluate.")
        with start_linkage_run():
            mlflow.log_metric("ref_evaluated", 0)
        return

    metrics, tables = evaluate_against_identifiers(
        identifier_links=identifier_links,
        product_candidates=_read(product_candidates_path, CANDIDATE_COLUMNS),
        product_sources=_read(product_sources_path, SOURCE_COLUMNS),
        product_retrieved=_read(product_retrieved_path, LINK_COLUMNS),
        product_links=_read(product_links_path, LINK_COLUMNS),
        offer_candidates=_read(offer_candidates_path, ["item_id"]),
        offer_clusters=_read(offer_clusters_path, ["item_id_candidate", "new_item_id"]),
        threshold=MATCHING_FEATURES["product"]["oeuvre"]["threshold"],
    )
    logger.info(f"Identifier reference metrics: {metrics}")

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    for name, table in tables.items():
        table.to_csv(os.path.join(OUTPUT_DIR, name), index=False)

    with start_linkage_run():
        mlflow.log_metrics(metrics)
        mlflow.log_artifacts(OUTPUT_DIR, artifact_path=OUTPUT_DIR)
