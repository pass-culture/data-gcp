import asyncio

import pandas as pd
from lancedb import connect_async

from src.constants import (
    DETAIL_COLUMNS,
    N_PROBES,
    REFINE_FACTOR,
)

DEFAULTS = ["_distance"]


class SemanticSpace:
    def __init__(
        self, model_path: str, table_name: str, distance_upper_bound: float
    ) -> None:
        self.uri = model_path
        self.distance_upper_bound = distance_upper_bound
        self.db = asyncio.run(self.connect_db())
        self.table = asyncio.run(self.open_table(table_name))
        # LanceDB caps ANN queries at 10 results by default; use the table size as
        # the limit so only the distance upper bound filters the neighbors.
        self.row_count = asyncio.run(self.table.count_rows())

    async def connect_db(self):
        return await connect_async(self.uri)

    async def open_table(self, table_name: str):
        return await self.db.open_table(table_name)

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
            .distance_range(upper_bound=self.distance_upper_bound)
            .limit(self.row_count)
        )
        results = await query.to_pandas(flatten=True)
        results = results.rename(columns={"item_id": "item_id_synchro"})
        return results
