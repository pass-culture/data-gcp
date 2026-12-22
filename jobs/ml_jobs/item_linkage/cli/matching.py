import asyncio

import mlflow
import pandas as pd
import typer
from loguru import logger
from tqdm import tqdm

from src.common.constants import PARQUET_BATCH_SIZE
from src.common.gcs import (
    read_parquet_files_from_gcs_directory,
    read_parquet_in_batches_gcs,
    upload_parquet,
)
from src.common.mlflow import start_linkage_run
from src.matching.clustering import assign_clusters as cluster_linked_offers
from src.matching.constants import METADATA_FEATURES, MODEL_PATH, RETRIEVAL_FILTERS
from src.matching.record_linkage import build_linkage_metrics, link_records
from src.matching.retrieval import generate_semantic_candidates, load_model
from src.matching.semantic_space import create_index_on_items_table, create_items_table

app = typer.Typer()


@app.command()
def build_index(
    input_path: str = typer.Option(
        default=...,
        help="GCS parquet path",
    ),
    linkage_type: str = typer.Option(
        default="product", help="Type of linkage to perform"
    ),
    batch_size: int = typer.Option(
        default=PARQUET_BATCH_SIZE,
        help="Batch size for reading the parquet file",
    ),
) -> None:
    """
    Load the items to match against into a LanceDB table and index it.
    """
    logger.info("Download and prepare table...")
    total_count = 0
    for chunk in read_parquet_in_batches_gcs(input_path, batch_size):
        chunk = chunk[["item_id", "vector", *RETRIEVAL_FILTERS]]
        logger.info(f"Processing chunk of length: {len(chunk)}")
        logger.info(f"chunk columns: {chunk.columns}")
        create_items_table(chunk, linkage_type)
        total_count += len(chunk)
    logger.info(f"Total rows processed: {total_count}")
    create_index_on_items_table(linkage_type)
    logger.info("LanceDB table and index created!")


@app.command()
def retrieve(
    batch_size: int = typer.Option(default=..., help="Batch size"),
    linkage_type: str = typer.Option(default=..., help="Linkage type"),
    input_path: str = typer.Option(default=..., help="Input table path"),
    output_path: str = typer.Option(default=..., help="Output table path"),
) -> None:
    """
    Search the index for the nearest items of every candidate, chunk by chunk.
    """
    model = load_model(MODEL_PATH, linkage_type)

    tqdm.pandas()
    linkage_by_chunk = []

    async def process_chunks():
        for chunk in tqdm(read_parquet_in_batches_gcs(input_path, batch_size)):
            logger.info(f"chunk length: {len(chunk)} ")
            linkage_candidates_chunk = await generate_semantic_candidates(model, chunk)
            logger.info(
                f"linkage_candidates_chunk length: {len(linkage_candidates_chunk)} "
            )
            linkage_by_chunk.append(linkage_candidates_chunk)
            logger.info(f"linkage_by_chunk length: {len(linkage_by_chunk)} ")

    asyncio.run(process_chunks())
    linkage_candidates = pd.concat(linkage_by_chunk)
    logger.info(f"linkage_candidates length: {len(linkage_candidates)} ")
    logger.info("Uploading linkage output..")
    upload_parquet(dataframe=linkage_candidates, gcs_path=f"{output_path}/data.parquet")


@app.command()
def link(
    linkage_type: str = typer.Option(default=..., help="Type of linkage to perform"),
    input_sources_path: str = typer.Option(default=...),
    input_candidates_path: str = typer.Option(default=...),
    linkage_candidates_path: str = typer.Option(default=...),
    output_path: str = typer.Option(default=..., help="Output GCS path"),
    unmatched_elements_path: str | None = typer.Option(
        default=None, help="Output GCS path for unmatched elements"
    ),
) -> None:
    """
    Match the retrieved pairs, log the counts to MLflow and upload the links and
    the unmatched candidates.
    """
    logger.info("Starting item linkage job")
    sources = read_parquet_files_from_gcs_directory(
        input_sources_path, columns=METADATA_FEATURES
    )
    logger.info(f"Loaded {len(sources)} items from sources")
    candidates = read_parquet_files_from_gcs_directory(
        input_candidates_path, columns=METADATA_FEATURES
    )
    logger.info(f"Loaded {len(candidates)} items from candidates")
    linkage_candidates = read_parquet_files_from_gcs_directory(linkage_candidates_path)
    logger.info(
        f"Loaded {len(linkage_candidates)} linkage candidates with columns: {linkage_candidates.columns}"
    )

    linkage_final, unmatched_elements, tied_offers_count = link_records(
        sources, candidates, linkage_candidates, linkage_type
    )

    metrics = build_linkage_metrics(
        linkage_type=linkage_type,
        sources_count=len(sources),
        candidates_count=len(candidates),
        linkage_final=linkage_final,
        tied_offers_count=tied_offers_count,
    )
    logger.info(f"Linkage metrics: {metrics}")
    with start_linkage_run():
        mlflow.log_metrics(metrics)
    upload_parquet(dataframe=linkage_final, gcs_path=f"{output_path}/data.parquet")
    upload_parquet(
        dataframe=unmatched_elements, gcs_path=f"{unmatched_elements_path}/data.parquet"
    )


@app.command()
def assign_clusters(
    input_path: str = typer.Option(default=..., help="GCS parquet path"),
    output_path: str = typer.Option(default=..., help="GCS parquet output path"),
) -> None:
    """
    Group the offer-workflow links into clusters with stable ids, and upload them.
    """
    linked_offers = read_parquet_files_from_gcs_directory(input_path)
    logger.info(f"linked_offers: {linked_offers.columns}")
    linked_offers_w_id_enriched = cluster_linked_offers(linked_offers)
    logger.info(f"linked_offers_w_id_enriched: {linked_offers_w_id_enriched.columns}")
    logger.info("Uploading linkage output..")
    upload_parquet(
        dataframe=linked_offers_w_id_enriched,
        gcs_path=f"{output_path}/data.parquet",
    )
