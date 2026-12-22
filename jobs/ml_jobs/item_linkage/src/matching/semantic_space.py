"""LanceDB vector index of the items to match against, and its search."""

import asyncio

import lancedb
import pandas as pd
from lancedb import connect_async
from lancedb.pydantic import LanceModel, Vector
from loguru import logger

from src.common.constants import MODEL_TYPE
from src.matching.constants import (
    DETAIL_COLUMNS,
    LANCEDB_BATCH_SIZE,
    MODEL_PATH,
    N_PROBES,
    NUM_PARTITIONS,
    NUM_SUB_VECTORS,
    REFINE_FACTOR,
    RETRIEVAL_FILTERS,
    SEMANTIC_RETRIEVAL_UPPER_BOUND,
)


def create_items_table(items_df: pd.DataFrame, linkage_type: str) -> None:
    """
    Create a LanceDB table from the given dataframe and create an index on it.

    Args:
        items_df (pd.DataFrame): The dataframe to create the table from.
    """

    class ItemModel(LanceModel):
        vector: Vector(MODEL_TYPE["n_dim"])
        item_id: str
        offer_subcategory_id: str
        edition: int | None

    def make_batches(df: pd.DataFrame, batch_size: int):
        """
        Yield successive batches of the dataframe.

        Args:
            df (pd.DataFrame): The dataframe to be batched.
            batch_size (int): The size of each batch. Default is 5000.

        Yields:
            pd.DataFrame: A batch of the dataframe.
        """
        for i in range(0, len(df), batch_size):
            yield df[i : i + batch_size]

    db = lancedb.connect(MODEL_PATH)
    if linkage_type in db.table_names():
        logger.info("LanceDB table already exists, inserting data...")
        tbl = db.open_table(linkage_type)
        tbl.add(
            make_batches(df=items_df, batch_size=LANCEDB_BATCH_SIZE),
        )
    else:
        logger.info("Creating LanceDB table...")
        db.create_table(
            linkage_type,
            make_batches(df=items_df, batch_size=LANCEDB_BATCH_SIZE),
            schema=ItemModel,
        )
        logger.info("LanceDB table created!")


def create_index_on_items_table(linkage_type: str) -> None:
    db = lancedb.connect(MODEL_PATH)
    table = db.open_table(linkage_type)
    logger.info(f"Creating index on LanceDB table {len(table)}...")
    table.create_index(
        metric="cosine",
        index_type="IVF_PQ",
        num_partitions=NUM_PARTITIONS,
        num_sub_vectors=NUM_SUB_VECTORS,
    )

    for feature in RETRIEVAL_FILTERS:
        logger.info(f"Creating index on feature: {feature}")
        table.create_scalar_index(feature, index_type="BITMAP")

    # Compact table fragments so each search opens fewer files at query time (avoids "Too many open files" EMFILE).
    logger.info("Compacting table fragments...")
    table.optimize()
    logger.info("Table compaction complete.")


DEFAULTS = ["_distance"]


class SemanticSpace:
    def __init__(self, model_path: str, linkage_type: str) -> None:
        self.uri = model_path
        self.db = asyncio.run(self.connect_db())
        self.table = asyncio.run(self.open_table(linkage_type))
        # LanceDB caps ANN queries at 10 results by default; use the table size as
        # the limit so only the distance upper bound filters the neighbors.
        self.row_count = asyncio.run(self.table.count_rows())

    async def connect_db(self):
        return await connect_async(self.uri)

    async def open_table(self, linkage_type: str):
        return await self.db.open_table(linkage_type)

    def build_filter(self, filters: dict) -> str:
        def predicate(k, v):
            if v is None or pd.isna(v):
                return f"({k} IS NULL)"
            if isinstance(v, bool):
                return f"({k} = {str(v).lower()})"
            if pd.api.types.is_integer(v):
                return f"({k} = {int(v)})"
            escaped = str(v).replace("'", "''")
            return f"({k} = '{escaped}')"

        return " AND ".join(predicate(k, v) for k, v in filters.items())

    async def search(
        self,
        vector,
        filters: dict,
    ) -> pd.DataFrame:
        query = (
            self.table.query()
            .where(self.build_filter(filters))
            .nearest_to(vector)
            .distance_type("cosine")
            .nprobes(N_PROBES)
            .refine_factor(REFINE_FACTOR)
            .select(columns=DETAIL_COLUMNS + DEFAULTS)
            .distance_range(upper_bound=SEMANTIC_RETRIEVAL_UPPER_BOUND)
            .limit(self.row_count)
        )
        results = await query.to_pandas(flatten=True)
        results = results.rename(columns={"item_id": "item_id_synchro"})
        return results
