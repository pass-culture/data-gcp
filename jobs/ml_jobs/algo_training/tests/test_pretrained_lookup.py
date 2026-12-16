import os

os.environ["TF_USE_LEGACY_KERAS"] = "1"

import json
from collections import OrderedDict
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest
import tensorflow as tf

from two_towers_model import train
from two_towers_model.models.two_towers_model import (
    TwoTowersModel,
    get_input_columns,
)
from two_towers_model.preprocess import get_features_by_type
from two_towers_model.utils.layers import PretrainedLookupLayer

CONFIG_PATH = Path(__file__).parents[1] / "two_towers_model/configs"
EMBEDDING_SIZE = 128
PROJECTION_SIZE = 32


def load_config(name: str) -> OrderedDict:
    with open(CONFIG_PATH / f"{name}.json") as config_file:
        return json.load(config_file, object_pairs_hook=OrderedDict)


@pytest.fixture
def gemma_config():
    return load_config("default-features")


@pytest.fixture
def vectors():
    rng = np.random.default_rng(0)
    return {
        f"item{i}": rng.normal(size=EMBEDDING_SIZE).astype("float32") for i in range(3)
    }


@pytest.fixture
def training_data():
    n_rows, n_items = 40, 4
    rng = np.random.default_rng(0)
    item_ids = [f"item{i % n_items}" for i in range(n_rows)]
    return pd.DataFrame(
        {
            "user_id": [f"user{i % 5}" for i in range(n_rows)],
            "user_theoretical_remaining_credit": rng.integers(0, 300, n_rows),
            "has_added_offer_to_favorites": rng.integers(0, 2, n_rows),
            "consult_offer": rng.integers(0, 50, n_rows),
            "booking_cnt": rng.integers(0, 10, n_rows),
            "item_id": item_ids,
            "offer_category_id": ["LIVRE", "CINEMA"] * (n_rows // 2),
            "offer_subcategory_id": ["LIVRE_PAPIER", "SEANCE_CINE"] * (n_rows // 2),
            "item_names": [f"name {i}" for i in item_ids],
            "item_rayons": ["rayon"] * n_rows,
            "item_author": ["author"] * n_rows,
            "item_performer": ["none"] * n_rows,
            "item_mean_stock_price": rng.integers(0, 50, n_rows),
            "item_booking_cnt": rng.integers(0, 100, n_rows),
            "item_favourite_cnt": rng.integers(0, 100, n_rows),
            "candidate_sampling_probability": np.full(n_rows, 0.25, dtype="float32"),
        }
    )


def test_lookup_layer_projects_and_zeroes_missing_ids(vectors):
    layer = PretrainedLookupLayer(
        embedding_size=EMBEDDING_SIZE, projection_size=PROJECTION_SIZE, vectors=vectors
    ).build_sequential_layer(np.array(["item0", "item1", "item_without_vector"]))
    lookup, embedding, projection = layer.layers

    output = layer(tf.constant(["item0", "item_without_vector", "unknown_item"]))
    embedded = embedding(lookup(tf.constant(["item1", "item_without_vector"])))

    assert output.shape == (3, PROJECTION_SIZE)
    np.testing.assert_allclose(embedded[0], vectors["item1"])
    np.testing.assert_array_equal(embedded[1], np.zeros(EMBEDDING_SIZE))
    assert not embedding.trainable
    assert projection.trainable


def test_get_input_columns_deduplicates_item_id(gemma_config):
    item_columns = get_input_columns(gemma_config["item_embedding_layers"])

    assert item_columns.count("item_id") == 1
    assert "item_semantic_embedding" not in item_columns
    assert item_columns == [
        name
        for name in gemma_config["item_embedding_layers"]
        if name != "item_semantic_embedding"
    ]


def test_preprocess_ignores_pretrained_lookup(gemma_config):
    string_features = get_features_by_type(
        gemma_config["item_embedding_layers"], ["string", "text", "pretrained"]
    )

    assert "item_semantic_embedding" not in string_features


def test_preprocess_keeps_the_ids_read_by_the_lookups(gemma_config):
    lookup_ids = {
        layer["input_feature"]
        for tower in ["user_embedding_layers", "item_embedding_layers"]
        for layer in gemma_config[tower].values()
        if layer["type"] == "pretrained_lookup"
    }
    string_features = get_features_by_type(
        gemma_config["user_embedding_layers"], ["string", "text", "pretrained"]
    ) + get_features_by_type(
        gemma_config["item_embedding_layers"], ["string", "text", "pretrained"]
    )

    assert lookup_ids == {"user_id", "item_id"}
    assert lookup_ids <= set(string_features)


@pytest.mark.parametrize(
    "tower, feature_name, id_column",
    [
        ("item_embedding_layers", "item_semantic_embedding", "item_id"),
        ("user_embedding_layers", "user_semantic_history", "user_id"),
    ],
)
def test_load_pretrained_vectors_keeps_training_ids(
    tower, feature_name, id_column, vectors
):
    config = load_config("default-features")[tower]
    vector_column = config[feature_name]["vector_column"]
    vectors_df = pd.DataFrame(
        {
            id_column: [*vectors, "id_not_in_training"],
            vector_column: [*vectors.values(), np.ones(EMBEDDING_SIZE)],
        }
    )
    training_data = pd.DataFrame({id_column: ["item0", "item1", "item2", "item3"]})
    with (
        patch.object(train, "read_from_gcs", return_value=vectors_df),
        patch.object(train.mlflow, "log_metric") as log_metric,
    ):
        loaded = train.load_pretrained_vectors(config, training_data)

    assert set(loaded[feature_name]) == {"item0", "item1", "item2"}
    np.testing.assert_allclose(loaded[feature_name]["item0"], vectors["item0"])
    log_metric.assert_called_once_with(f"{feature_name}_coverage", 0.75)


@pytest.mark.parametrize("env", ["stg", "prod"])
def test_load_pretrained_vectors_fails_without_any_vector(gemma_config, env):
    vectors_df = pd.DataFrame({"item_id": [], "all_items_metadata_embedding_128": []})
    with (
        patch.object(train, "ENV_SHORT_NAME", env),
        patch.object(train, "read_from_gcs", return_value=vectors_df),
        patch.object(train.mlflow, "log_metric"),
        pytest.raises(ValueError, match="item_semantic_embedding"),
    ):
        train.load_pretrained_vectors(
            gemma_config["item_embedding_layers"], pd.DataFrame({"item_id": ["item0"]})
        )


def test_load_pretrained_vectors_only_warns_without_any_vector_in_dev(gemma_config):
    vectors_df = pd.DataFrame({"item_id": [], "all_items_metadata_embedding_128": []})
    with (
        patch.object(train, "ENV_SHORT_NAME", "dev"),
        patch.object(train, "read_from_gcs", return_value=vectors_df),
        patch.object(train.mlflow, "log_metric"),
    ):
        loaded = train.load_pretrained_vectors(
            gemma_config["item_embedding_layers"], pd.DataFrame({"item_id": ["item0"]})
        )

    assert loaded == {"item_semantic_embedding": {}}


@pytest.mark.parametrize(
    "config_name",
    ["default-features", "previous-features-20261216"],
)
def test_two_towers_model_with_pretrained_lookup(config_name, vectors, training_data):
    config = load_config(config_name)
    user_config = config["user_embedding_layers"]
    item_config = config["item_embedding_layers"]
    user_columns = get_input_columns(user_config)
    item_columns = get_input_columns(item_config)
    user_vectors = {
        f"user{i}": vector for i, vector in enumerate(list(vectors.values())[:2])
    }
    model = TwoTowersModel(
        data=training_data,
        user_features_config=user_config,
        item_features_config=item_config,
        user_columns=user_columns,
        item_columns=item_columns,
        embedding_size=16,
        pretrained_vectors={
            "item_semantic_embedding": vectors,
            "user_semantic_history": user_vectors,
        },
    )
    model.set_task()
    features = train.convert_df_to_tensor_dict(training_data)

    item_embeddings = model.item_model({name: features[name] for name in item_columns})
    user_embeddings = model.user_model({name: features[name] for name in user_columns})
    loss = model.compute_loss(features, training=True)

    assert item_embeddings.shape == user_embeddings.shape == (len(training_data), 16)
    np.testing.assert_allclose(np.linalg.norm(item_embeddings, axis=1), 1, rtol=1e-5)
    np.testing.assert_allclose(np.linalg.norm(user_embeddings, axis=1), 1, rtol=1e-5)
    assert np.isfinite(loss.numpy())
