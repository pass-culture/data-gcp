"""cluster step: group the matched offers into connected components."""

from loguru import logger

from src.clustering.graph import build_clusters
from src.common.gcs import upload_parquet
from src.common.io import read_parquet_files_from_gcs_directory
from src.config import WorkflowConfig
from src.workflows.paths import WorkflowPaths


def run(*, config: WorkflowConfig, paths: WorkflowPaths) -> None:
    """
    Build a graph of the matched pairs and keep its connected components.

    This function:
      1) Builds a graph whose edges are the matched pairs, and labels each pair with its connected component.
      2) Keeps the components with at least clustering.min_edges pairs, and drops the self-pairs.
      3) Saves one row per offer and component, with the candidate columns, under <run>/<workflow>/clusters.
         assign_ids then gives each component its id.

    Args:
        config (WorkflowConfig): The workflow config (configs/workflows/<workflow>.yaml).
        paths (WorkflowPaths): The GCS layout of the run.
    """
    linked_offers = read_parquet_files_from_gcs_directory(paths.matches)
    logger.info(f"linked_offers: {linked_offers.columns}")
    clusters = build_clusters(linked_offers, config.clustering.min_edges)
    logger.info(f"clusters: {clusters.columns}")
    logger.info("Uploading clusters..")
    upload_parquet(dataframe=clusters, gcs_path=f"{paths.clusters}/data.parquet")
