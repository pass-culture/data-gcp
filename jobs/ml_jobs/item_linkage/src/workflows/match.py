"""match step: score the retrieved pairs, keep the best match of each candidate, list the unmatched ones."""

import pandas as pd
import recordlinkage
from loguru import logger

from src.common.gcs import upload_parquet
from src.common.io import read_parquet_files_from_gcs_directory
from src.common.mlflow import log_metrics_to_run
from src.config import WorkflowConfig
from src.constants import METADATA_FEATURES
from src.matching.link import (
    extract_unmatched_elements,
    multiprocess_matching,
    postprocess_matching,
    prepare_links_and_extract_ids,
    setup_matching,
)
from src.workflows.paths import WorkflowPaths


def run(*, config: WorkflowConfig, paths: WorkflowPaths) -> None:
    """
    Perform record linkage and upload the results to GCS.

    This function:
      1) Reads the targets data (the products, or the candidates themselves).
      2) Reads the candidates data.
      3) Reads the retrieved pairs.
      4) Performs record linkage using configured block and compare operations.
      5) Identifies the unmatched candidates and saves them.
      6) Writes the matched pairs, best score per candidate, under <run>/<workflow>/matches. A product
         tie (several products with the same score) keeps every tied pair: assign_ids picks one.

    Args:
        config (WorkflowConfig): The workflow config (configs/workflows/<workflow>.yaml).
        paths (WorkflowPaths): The GCS layout of the run.
    """
    logger.info(f"Starting item linkage job for the {config.name} workflow")
    matching = config.matching
    indexer_per_candidates = recordlinkage.index.Block(on="candidates_id")

    sources = read_parquet_files_from_gcs_directory(
        paths.targets(config), columns=METADATA_FEATURES
    )
    logger.info(f"Loaded {len(sources)} items from sources")
    candidates = read_parquet_files_from_gcs_directory(
        paths.candidates, columns=METADATA_FEATURES
    )
    logger.info(f"Loaded {len(candidates)} items from candidates")
    catalog = pd.concat([sources, candidates]).drop_duplicates(subset="item_id")
    logger.info(f"catalog: {len(catalog)} items")
    logger.info(f"catalog columns: {catalog.columns}")
    linkage_candidates = read_parquet_files_from_gcs_directory(paths.retrieval)
    logger.info(
        f"Loaded {len(linkage_candidates)} linkage candidates with columns: {linkage_candidates.columns}"
    )
    links_candidate_source, candidates_linked_ids, sources_retrived_ids = (
        prepare_links_and_extract_ids(indexer_per_candidates, linkage_candidates)
    )

    candidates_linked_clean = candidates_linked_ids.merge(
        catalog, on="item_id", how="left"
    )
    sources_retrived_clean = sources_retrived_ids.merge(
        catalog, on="item_id", how="left"
    )
    logger.info(
        f"Prepared tables for linkage: {len(links_candidate_source)} candidate links"
    )
    logger.info(f"candidates_linked_clean.columns: {candidates_linked_clean.columns}")
    logger.info(
        f"Prepared tables for linkage: {candidates_linked_clean.item_id.nunique()} distinct candidates"
    )
    logger.info(
        f"Prepared tables for linkage: {sources_retrived_clean.item_id.nunique()} distinct item synchro retrived"
    )
    logger.info("Starting record linkage...")
    comparator = setup_matching(matching.features)
    matches = multiprocess_matching(
        links_candidate_source,
        comparator,
        {name: feature.threshold for name, feature in matching.features.items()},
        matching.matches_required,
        candidates_linked_clean,
        sources_retrived_clean,
    )
    logger.info(f"Found {len(matches)} matches")
    linkage_final, num_duplicate_matches = postprocess_matching(
        matches, candidates_linked_clean, sources_retrived_clean, matching.rank_by
    )
    logger.info(f"Matched pairs: {len(linkage_final)}")
    unmatched_elements = extract_unmatched_elements(candidates, linkage_final)
    logger.info(f"Unmatched elements: {len(unmatched_elements)}")

    log_metrics_to_run(
        paths.run_path,
        {
            f"sources_{config.name}_count": len(sources),
            f"candidates_{config.name}_count": len(candidates),
            f"matches_{config.name}_count": len(linkage_final),
            f"duplicated_matches_{config.name}_count": num_duplicate_matches,
        },
    )
    upload_parquet(dataframe=linkage_final, gcs_path=f"{paths.matches}/data.parquet")
    upload_parquet(
        dataframe=unmatched_elements, gcs_path=f"{paths.unmatched}/data.parquet"
    )
