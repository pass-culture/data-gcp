import json
from multiprocessing.pool import ThreadPool

import fsspec
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import typer
from loguru import logger

from commons.constants import CONFIGS_PATH, MODEL_DIR, STORAGE_PATH
from commons.data_collect_queries import list_parquet_files, read_parquet


def get_features_by_type(feature_layers: dict, layer_types: list):
    return [
        col for col, layer in feature_layers.items() if layer["type"] in layer_types
    ]


def fill_missing_vectors(column: pd.Series, size: int) -> pd.Series:
    """Missing or empty vectors (items without a precomputed embedding) become zeros,
    so every row has an array of at least `size` floats.

    >>> fill_missing_vectors(pd.Series([[1.0, 2.0], None, []]), 2).map(lambda v: v.tolist()).tolist()
    [[1.0, 2.0], [0.0, 0.0], [0.0, 0.0]]
    """
    zeros = np.zeros(size, dtype=np.float32)
    return column.map(
        lambda vector: zeros
        if vector is None or len(vector) == 0
        else np.asarray(vector, dtype=np.float32)
    )


def parquet_columns(file: str) -> list:
    """Column names of a parquet file (local or gs://), from its schema only."""
    with fsspec.open(file, "rb") as handle:
        return pq.ParquetFile(handle).schema_arrow.names


def needed_columns(feature_layers: list, available: list) -> list:
    """Columns to read: the features of the given towers, plus user_id and event_date
    when present (evaluation, most recent features), in the file's order.

    >>> needed_columns([{"price": {"type": "int"}}], ["item_id", "price", "user_id", "x"])
    ['price', 'user_id']
    """
    wanted = {
        layer.get("input", col) if layer["type"] == "vector_lookup" else col
        for layers in feature_layers
        for col, layer in layers.items()
    } | {"user_id", "event_date"}
    return [col for col in available if col in wanted]


def as_category(column: pd.Series) -> pd.Series:
    """A string / categorical feature as strings, nulls to "none". A numeric column
    declared as a category (e.g. a deposit amount) becomes its integer values as text,
    "150" rather than "150.0" (pandas reads an int column with nulls as floats), value
    by value. This includes BigQuery NUMERIC columns, which pandas reads as Decimal
    objects.

    >>> as_category(pd.Series([150.0, None, 20.0])).tolist()
    ['150', 'none', '20']
    >>> from decimal import Decimal
    >>> as_category(pd.Series([Decimal("150"), None, Decimal("20.50")])).tolist()
    ['150', 'none', '20.5']
    >>> as_category(pd.Series(["a", None])).tolist()
    ['a', 'none']
    """
    values = column.dropna()
    if column.dtype == object and len(values) and not isinstance(values.iloc[0], str):
        column = pd.to_numeric(column)  # Decimal (BigQuery NUMERIC) -> float
    if pd.api.types.is_numeric_dtype(column) and not pd.api.types.is_bool_dtype(column):
        # value by value, so a value gets the same text in every file (preprocessed
        # one by one): whole numbers without ".0", others as they are
        numbers = column.astype("float64")
        whole = numbers == numbers.round()
        text = numbers.astype(str)
        text[whole] = numbers[whole].astype("int64").astype(str)
        return text.where(numbers.notna(), "none")
    return column.fillna("none")


def clean_features(raw_data: pd.DataFrame, feature_layers: list) -> pd.DataFrame:
    """Keeps and cleans the features of the given towers' configs.

    Integers: nulls to 0, cast to int; strings and texts: nulls to "none", numeric
    columns declared as strings turned into text categories (as_category); vectors:
    missing ones to zeros. Also keeps user_id (evaluation) when there are user
    features, and event_date when present (features at the date of each event).

    >>> raw = pd.DataFrame({"item_id": ["a", None], "price": [1.5, None], "x": [1, 2]})
    >>> layers = [{"item_id": {"type": "string"}, "price": {"type": "int"}}]
    >>> clean_features(raw, layers).to_dict("list")
    {'price': [1, 0], 'item_id': ['a', 'none']}
    """
    integer_features = [
        col
        for layers in feature_layers
        for col in get_features_by_type(layers, ["int"])
    ]
    string_features = [
        col
        for layers in feature_layers
        for col in get_features_by_type(layers, ["string", "text", "pretrained"])
    ]
    vector_sizes = {
        col: layer.get("input_dim", 128)
        for layers in feature_layers
        for col, layer in layers.items()
        if layer["type"] == "vector"
    }
    # the "input" column of a vector_lookup feature (e.g. item_id) is a string id
    for layers in feature_layers:
        for col, layer in layers.items():
            column = layer.get("input", col)
            if (
                layer["type"] == "vector_lookup"
                and column in raw_data.columns
                and column not in string_features
            ):
                string_features.append(column)
    # user_id is needed for evaluation even when it is not a feature of the model
    if (
        "user_id" in raw_data.columns
        and "user_id" not in integer_features + string_features
    ):
        string_features.append("user_id")
    # Training data with features at the date of each event: keep the date so that
    # train.py takes each user's and item's most recent features for the embeddings.
    date_columns = ["event_date"] if "event_date" in raw_data.columns else []
    return (
        raw_data[integer_features + string_features + list(vector_sizes) + date_columns]
        .assign(
            **{col: lambda df, col=col: as_category(df[col]) for col in string_features}
        )
        .fillna({col: 0 for col in integer_features})
        .astype({col: "int" for col in integer_features})
        .assign(
            **{
                col: lambda df, col=col, size=size: fill_missing_vectors(df[col], size)
                for col, size in vector_sizes.items()
            }
        )
    )


def preprocess(
    config_file_name: str = typer.Option(
        ...,
        help="Name of the config file containing feature informations",
    ),
    input_dataframe_file_name: str = typer.Option(
        ...,
        help="Name of the dataframe we want to clean",
    ),
    output_dataframe_file_name: str = typer.Option(
        ...,
        help="Name of the cleaned dataframe",
    ),
    max_workers: int = typer.Option(
        4,
        help="Files preprocessed at the same time (memory: about this many files)",
    ),
    tower: str = typer.Option(
        "both",
        help="Features to keep: both towers (training data), or only the user or item "
        "tower (evaluation tables of users or candidate items at the cutoff)",
    ),
):
    """
    Preprocessing steps:
        - Fill integer null values with 0
        - Fill string null values with "none"
        - Convert numerical columns to int
        - Fill missing vector features (precomputed embeddings) with zeros
        - Keep event_date when present (features at the date of each event)
    """
    with open(
        f"{MODEL_DIR}/{CONFIGS_PATH}/{config_file_name}.json",
        mode="r",
        encoding="utf-8",
    ) as config_file:
        features = json.load(config_file)

    towers = {
        "both": ["user_embedding_layers", "item_embedding_layers"],
        "user": ["user_embedding_layers"],
        "item": ["item_embedding_layers"],
    }[tower]
    feature_layers = [features[name] for name in towers]

    # File by file: memory bounded by a few exported files, not the whole table.
    files = list_parquet_files(STORAGE_PATH, input_dataframe_file_name)
    columns = needed_columns(feature_layers, parquet_columns(files[0])) if files else []
    logger.info(f"Preprocessing {len(files)} files, columns {columns}")

    def preprocess_file(index_and_file):
        index, file = index_and_file
        clean_features(read_parquet(file, columns=columns), feature_layers).to_parquet(
            f"{STORAGE_PATH}/{output_dataframe_file_name}/data-{index:05d}.parquet"
        )

    with ThreadPool(processes=max(1, min(max_workers, len(files)))) as pool:
        pool.map(preprocess_file, enumerate(files))


if __name__ == "__main__":
    typer.run(preprocess)
