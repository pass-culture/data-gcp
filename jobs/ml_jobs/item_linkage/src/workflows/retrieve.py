"""retrieve step: index the workflow's targets in LanceDB, then search the neighbours of each candidate."""

from loguru import logger

from src.config import WorkflowConfig
from src.retrieval.candidates import search_candidates
from src.retrieval.index import build_index
from src.workflows.paths import WorkflowPaths


def run(*, config: WorkflowConfig, paths: WorkflowPaths, batch_size: int) -> None:
    """
    Retrieve the candidate → target pairs of one workflow.

    This function:
      1) Builds the LanceDB table of the targets (the products, or the candidates themselves), named after the
         workflow, with a scalar index on each retrieval filter.
      2) Searches, for each candidate, the targets with the same filter values within the cosine-distance bound.
      3) Writes the pairs under <run>/<workflow>/retrieval.

    Args:
        config (WorkflowConfig): The workflow config (configs/workflows/<workflow>.yaml).
        paths (WorkflowPaths): The GCS layout of the run.
        batch_size (int): The batch size for reading the parquet files.
    """
    retrieval = config.retrieval
    logger.info(f"Building the {config.name} index from {paths.targets(config)}...")
    build_index(
        input_path=f"{paths.targets(config)}/data-*.parquet",
        table_name=config.name,
        filters=retrieval.filters,
        batch_size=batch_size,
    )
    logger.info(f"Searching neighbours of the {config.name} candidates...")
    search_candidates(
        batch_size=batch_size,
        table_name=config.name,
        filters=retrieval.filters,
        distance_upper_bound=retrieval.distance_upper_bound,
        input_path=f"{paths.candidates}/data-*.parquet",
        output_path=paths.retrieval,
    )
