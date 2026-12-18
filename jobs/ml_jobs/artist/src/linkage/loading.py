import pandas as pd
from loguru import logger


def load_wikidata(wiki_file_path: str) -> pd.DataFrame:
    """Load the Wikidata extraction published by the artist_wikidata_dump DAG."""
    logger.info(f"Loading Wikidata from {wiki_file_path}")

    return pd.read_parquet(wiki_file_path)
