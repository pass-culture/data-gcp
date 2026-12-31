"""assign_ids step: give each linked offer its item_id, and write the output contract."""

from loguru import logger

from src.clustering.graph import COMPONENT_COLUMN
from src.common.contract import build_links
from src.common.gcs import upload_parquet
from src.common.io import read_parquet_files_from_gcs_directory
from src.common.mlflow import log_metrics_to_run
from src.config import WorkflowConfig
from src.constants import PREVIOUS_ITEM_ID_COLUMN
from src.identity.ids import assign_cluster_ids, resolve_product_ties
from src.workflows.paths import WorkflowPaths


def run(
    *, config: WorkflowConfig, paths: WorkflowPaths, recompute_product_ties: bool
) -> None:
    """
    Assign the item_id of every linked offer.

    This function:
      1) id_from target: reads the matched pairs and keeps one product per candidate (resolve_product_ties:
         its previous item_id, then the oldest product), flagging ties in has_product_tie.
      2) id_from anchor: reads the clusters and names each one item_cluster_o<smallest offer_id>.
      3) Saves the linked offers with the match details under <run>/<workflow>/assigned (read by evaluate), and
         the output contract under <run>/<workflow>/links (loaded into sandbox.linked_<workflow>).

    Args:
        config (WorkflowConfig): The workflow config (configs/workflows/<workflow>.yaml).
        paths (WorkflowPaths): The GCS layout of the run.
        recompute_product_ties (bool): id_from target only: resolve ties without preferring the previous
            item_id (see resolve_product_ties).
    """
    if config.identity.id_from == "target":
        linkage = read_parquet_files_from_gcs_directory(paths.matches)
        previous_item_ids = read_parquet_files_from_gcs_directory(
            paths.candidates, columns=["item_id", PREVIOUS_ITEM_ID_COLUMN]
        )
        assigned = resolve_product_ties(
            linkage, previous_item_ids, keep_previous_link=not recompute_product_ties
        )
        logger.info(
            f"Resolved product ties: {int(assigned['has_product_tie'].sum())} "
            "candidates had several products with the same score"
        )
        links = build_links(
            assigned["item_id_candidate"],
            assigned["item_id_synchro"],
            config.link_method,
            assigned["has_product_tie"],
        )
    else:
        clusters = read_parquet_files_from_gcs_directory(paths.clusters)
        assigned = assign_cluster_ids(clusters, COMPONENT_COLUMN)
        links = build_links(
            assigned["item_id_candidate"],
            assigned["new_item_id"],
            config.link_method,
            False,
        )
    logger.info(f"Final linkage: {len(links)} linked items")
    log_metrics_to_run(paths.run_path, {f"links_{config.name}_count": len(links)})
    upload_parquet(dataframe=assigned, gcs_path=f"{paths.assigned}/data.parquet")
    upload_parquet(dataframe=links, gcs_path=f"{paths.links}/data.parquet")
