"""select step: build a workflow's candidates (and product targets) from the preprocessed pools.

Replaces prepare-tables: the per-workflow branches of filter_candidates are now the `candidates` and `targets`
sections of the workflow config.
"""

from typing import Callable

import pandas as pd
from loguru import logger

from src.candidates.offers import select_offers
from src.common.gcs import upload_parquet
from src.common.io import (
    read_parquet_files_from_gcs_directory,
    read_parquet_in_batches_gcs,
)
from src.config import WorkflowConfig, excluded_subcategories
from src.targets.products import select_products
from src.workflows.paths import WorkflowPaths


def select_in_batches(
    label: str,
    input_path: str,
    output_path: str,
    batch_size: int,
    select: Callable[[pd.DataFrame], pd.DataFrame],
) -> None:
    """Read parquet in batches from GCS, keep the selected rows, upload one file per batch."""
    for i, chunk in enumerate(read_parquet_in_batches_gcs(input_path, batch_size)):
        logger.info(f"{label} - raw count: {len(chunk)} items")

        chunk_ready = select(chunk)
        logger.info(f"{label} - post-filter count: {len(chunk_ready)} items")

        chunk_output_path = f"{output_path}/data-{i + 1}.parquet"
        logger.info(f"{label} - uploading to {chunk_output_path} ...")
        upload_parquet(dataframe=chunk_ready, gcs_path=chunk_output_path)


def run(*, config: WorkflowConfig, paths: WorkflowPaths, batch_size: int) -> None:
    """
    Select the candidates and targets of one workflow.

    This function:
      1) Reads the preprocessed candidates pool in batches and keeps the workflow's candidates: its
         subcategories, or every subcategory but those of exclude_subcategories_of plus the unmatched offers of
         from_unmatched_of.
      2) For product targets, reads the preprocessed sources and keeps the products in targets.subcategories.
      3) Writes them under <run>/<workflow>/candidates and <run>/<workflow>/targets.

    Args:
        config (WorkflowConfig): The workflow config (configs/workflows/<workflow>.yaml).
        paths (WorkflowPaths): The GCS layout of the run.
        batch_size (int): The number of rows to read per batch from Parquet.
    """
    logger.info(f"Selecting candidates and targets for the {config.name} workflow...")
    candidates = config.candidates
    excluded = excluded_subcategories(config)
    unmatched_ids = (
        read_parquet_files_from_gcs_directory(
            paths.unmatched_of(candidates.from_unmatched_of), columns=["item_id"]
        )
        if candidates.from_unmatched_of
        else None
    )
    select_in_batches(
        label="Candidates",
        input_path=f"{paths.candidates_clean}/data-*.parquet",
        output_path=paths.candidates,
        batch_size=batch_size,
        select=lambda chunk: select_offers(
            chunk, candidates.subcategories, excluded, unmatched_ids
        ),
    )

    if config.targets.type == "products":
        subcategories = config.targets.subcategories
        select_in_batches(
            label="Sources",
            input_path=f"{paths.sources_clean}/data-*.parquet",
            output_path=paths.products,
            batch_size=batch_size,
            select=lambda chunk: select_products(chunk, subcategories),
        )
