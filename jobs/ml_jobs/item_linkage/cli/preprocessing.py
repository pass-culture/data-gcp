import typer
from loguru import logger

from src.common.constants import PARQUET_BATCH_SIZE
from src.common.gcs import (
    read_parquet_files_from_gcs_directory,
    read_parquet_in_batches_gcs,
    upload_parquet,
)
from src.preprocessing.cleaning import preprocess_catalog, preprocess_embeddings
from src.preprocessing.tables import filter_candidates

app = typer.Typer()


@app.command()
def clean(
    input_path: str = typer.Option(..., help="Path to the input catalog"),
    output_path: str = typer.Option(..., help="Path to save the processed catalog"),
    batch_size: int = typer.Option(
        default=PARQUET_BATCH_SIZE,
        help="Batch size for reading the parquet file",
    ),
):
    """
    Process the input catalog in batches: clean the tables and L2-normalize the embeddings.
    """
    for i, chunk in enumerate(read_parquet_in_batches_gcs(input_path, batch_size)):
        logger.info(f"Processing chunk {i + 1}...")
        clean_catalog = preprocess_catalog(chunk)
        chunk_ready = preprocess_embeddings(clean_catalog)
        chunk_output_path = f"{output_path}/data-{i + 1}.parquet"
        logger.info(f"Saving processed chunk to {chunk_output_path}...")
        upload_parquet(
            dataframe=chunk_ready,
            gcs_path=chunk_output_path,
        )
        logger.info(f"Chunk {i + 1} processed and saved.")


def _split_in_batches(
    label: str,
    input_path: str,
    output_path: str,
    linkage_type: str,
    batch_size: int,
    unmatched_elements_path: str | None = None,
):
    """Read parquet in batches from GCS, keep the rows of the workflow, and upload."""
    unmatched_elements_ids = (
        read_parquet_files_from_gcs_directory(
            unmatched_elements_path, columns=["item_id"]
        )
        if unmatched_elements_path
        else None
    )

    for i, chunk in enumerate(read_parquet_in_batches_gcs(input_path, batch_size)):
        logger.info(f"{label} - raw count: {len(chunk)} items")

        chunk_ready = filter_candidates(linkage_type, chunk, unmatched_elements_ids)
        logger.info(f"{label} - post-filter count: {len(chunk_ready)} items")

        chunk_output_path = f"{output_path}/data-{i + 1}.parquet"
        logger.info(f"{label} - uploading to {chunk_output_path} ...")
        upload_parquet(dataframe=chunk_ready, gcs_path=chunk_output_path)


@app.command()
def split(
    linkage_type: str = typer.Option("true", help="Type of linkage to perform"),
    input_candidates_path: str = typer.Option(..., help="Path to the input catalog"),
    output_candidates_path: str = typer.Option(
        ..., help="Path to save the processed catalog"
    ),
    input_sources_path: str | None = typer.Option(
        None, help="Path to the input catalog"
    ),
    output_sources_path: str | None = typer.Option(
        None, help="Path to save the processed catalog"
    ),
    batch_size: int = typer.Option(
        PARQUET_BATCH_SIZE, help="Batch size for reading the parquet file"
    ),
    unmatched_elements_path: str | None = typer.Option(None, help="Unmatched elements"),
):
    """
    Keep the candidates (and sources) of one workflow: synchro subcategories for
    `product`; the other subcategories plus the product leftovers for `offer`.
    """
    logger.info(f"Preparing tables for {linkage_type} linkage...")

    logger.info("Processing candidates...")
    _split_in_batches(
        label="Candidates",
        input_path=input_candidates_path,
        output_path=output_candidates_path,
        linkage_type=linkage_type,
        batch_size=batch_size,
        unmatched_elements_path=unmatched_elements_path,
    )

    if input_sources_path and output_sources_path:
        logger.info("Processing sources...")
        _split_in_batches(
            label="Sources",
            input_path=input_sources_path,
            output_path=output_sources_path,
            linkage_type=linkage_type,
            batch_size=batch_size,
            unmatched_elements_path=None,
        )
