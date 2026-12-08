import json
from multiprocessing import cpu_count

import numpy as np
import pandas as pd
import typer

from commons.constants import CONFIGS_PATH, MODEL_DIR, STORAGE_PATH
from commons.data_collect_queries import read_from_gcs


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
):
    """
    Preprocessing steps:
        - Fill integer null values with 0
        - Fill string null values with "none"
        - Convert numerical columns to int
        - Fill missing vector features (precomputed embeddings) with zeros
        - Keep event_date when present (features at the date of each event)
    """
    raw_data = read_from_gcs(
        storage_path=STORAGE_PATH,
        table_name=input_dataframe_file_name,
        max_process=max(cpu_count() // 2, 1),
    )

    with open(
        f"{MODEL_DIR}/{CONFIGS_PATH}/{config_file_name}.json",
        mode="r",
        encoding="utf-8",
    ) as config_file:
        features = json.load(config_file)

    integer_features = get_features_by_type(
        feature_layers=features["user_embedding_layers"], layer_types=["int"]
    ) + get_features_by_type(
        feature_layers=features["item_embedding_layers"], layer_types=["int"]
    )
    string_features = get_features_by_type(
        feature_layers=features["user_embedding_layers"],
        layer_types=["string", "text", "pretrained"],
    ) + get_features_by_type(
        feature_layers=features["item_embedding_layers"],
        layer_types=["string", "text", "pretrained"],
    )

    vector_sizes = {
        col: layer.get("input_dim", 128)
        for layers in (
            features["user_embedding_layers"],
            features["item_embedding_layers"],
        )
        for col, layer in layers.items()
        if layer["type"] == "vector"
    }
    # This cover the case were 'user_id' is not a features of the model
    # Since we need user_id for evaluation purposes
    if "user_id" not in integer_features + string_features:
        string_features.append("user_id")
    # Training data with features at the date of each event: keep the date so that
    # train.py takes each user's and item's most recent features for the embeddings.
    date_columns = ["event_date"] if "event_date" in raw_data.columns else []
    (
        raw_data[integer_features + string_features + list(vector_sizes) + date_columns]
        .fillna({col: "none" for col in string_features})
        .fillna({col: 0 for col in integer_features})
        .astype({col: "int" for col in integer_features})
        .assign(
            **{
                col: lambda df, col=col, size=size: fill_missing_vectors(df[col], size)
                for col, size in vector_sizes.items()
            }
        )
    ).to_parquet(f"{STORAGE_PATH}/{output_dataframe_file_name}/data.parquet")


if __name__ == "__main__":
    typer.run(preprocess)
