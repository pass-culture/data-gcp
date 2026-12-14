import os

################################  To use Keras 2 instead of 3  ################################
# See [TensorFlow + Keras 2 backwards compatibility section](https://keras.io/getting_started/)
os.environ["TF_USE_LEGACY_KERAS"] = "1"
###############################################################################################

import numpy as np
import pandas as pd
import pytest
import tensorflow as tf

from two_towers_model.models.two_towers_model import TwoTowersModel
from two_towers_model.train import id_vocabularies, input_columns
from two_towers_model.utils.layers import IdDropout

USER_CONFIG = {
    "user_id": {
        "type": "string",
        "embedding_size": 4,
        "min_core": 2,
        "id_dropout": 0.2,
    },
    "booking_cnt": {"type": "int", "embedding_size": 1},
}
ITEM_CONFIG = {
    "item_id": {
        "type": "string",
        "embedding_size": 4,
        "min_core": 2,
        "id_dropout": 0.2,
    },
    "item_metadata_embedding": {
        "type": "vector_lookup",
        "input": "item_id",
        "embedding_size": 3,
        "input_dim": 4,
    },
}


@pytest.fixture
def data():
    # u1, u2 x a, b form the 2-core; u3 and c are outside it
    return pd.DataFrame(
        {
            "user_id": ["u1", "u1", "u2", "u2", "u3", "u1"],
            "booking_cnt": [1, 1, 3, 3, 0, 1],
            "item_id": ["a", "b", "a", "b", "c", "c"],
            "candidate_sampling_probability": np.full(6, 0.2, dtype=np.float32),
        }
    )


@pytest.fixture
def model(data):
    vectors = np.arange(3 * 6, dtype=np.float32).reshape(3, 6)
    model = TwoTowersModel(
        data=data,
        user_features_config=USER_CONFIG,
        item_features_config=ITEM_CONFIG,
        user_columns=input_columns(USER_CONFIG),
        item_columns=input_columns(ITEM_CONFIG),
        embedding_size=4,
        vector_tables={"item_metadata_embedding": (np.array(["a", "b", "c"]), vectors)},
        id_vocabularies=id_vocabularies(data, USER_CONFIG, ITEM_CONFIG),
    )
    model.set_task()
    return model


def test_id_dropout_only_in_training():
    ids = tf.constant(np.arange(1, 10_001, dtype=np.int64))
    layer = IdDropout(0.3)
    assert np.array_equal(layer(ids, training=False).numpy(), ids.numpy())
    dropped = (layer(ids, training=True).numpy() == 0).mean()
    assert 0.25 < dropped < 0.35


def test_id_dropout_rejects_rate_one():
    with pytest.raises(ValueError):
        IdDropout(1.0)


def test_ids_outside_the_k_core_map_to_unknown(model):
    user_lookup = model.user_model._embedding_layers["user_id"].layers[0]
    item_lookup = model.item_model._embedding_layers["item_id"].layers[0]
    assert user_lookup(tf.constant(["u3"])).numpy().tolist() == [0]
    assert item_lookup(tf.constant(["c"])).numpy().tolist() == [0]
    assert 0 not in user_lookup(tf.constant(["u1", "u2"])).numpy()
    assert sorted(item_lookup.get_vocabulary()[1:]) == ["a", "b"]


def test_vector_lookup_keeps_every_item_and_is_frozen(model):
    block = model.item_model._embedding_layers["item_metadata_embedding"]
    # the semantic table is not gated: item c (outside the k-core) has its vector
    assert block.layers[0](tf.constant(["c"])).numpy().tolist() == [3]
    embedding = block.layers[1]
    assert not embedding.trainable
    assert embedding.get_weights()[0].shape == (4, 4)
    assert np.all(embedding.get_weights()[0][0] == 0)
    out = block(tf.constant(["a", "c"])).numpy()
    assert out.shape == (2, 3)  # LayerNorm output: mean 0 per row
    assert np.allclose(out.mean(axis=1), 0, atol=1e-5)


def test_model_trains_one_step(model, data):
    features = {
        column: tf.constant(
            data[column].to_numpy(),
            dtype=tf.string if data[column].dtype == object else None,
        )
        for column in data.columns
    }
    optimizer = tf.keras.optimizers.Adam(0.1)
    frozen = model.item_model._embedding_layers["item_metadata_embedding"].layers[1]
    before = frozen.get_weights()[0].copy()
    with tf.GradientTape() as tape:
        loss = model.compute_loss(features, training=True)
    gradients = tape.gradient(loss, model.trainable_variables)
    optimizer.apply_gradients(zip(gradients, model.trainable_variables))
    assert np.isfinite(loss.numpy())
    assert np.array_equal(frozen.get_weights()[0], before)


def test_export_towers_reload_with_the_same_embeddings(model, data, tmp_path):
    import json

    from two_towers_model.utils.export import export_two_tower_model

    user_columns, item_columns = input_columns(USER_CONFIG), input_columns(ITEM_CONFIG)
    users = data[user_columns].drop_duplicates("user_id").reset_index(drop=True)
    items = data[item_columns].drop_duplicates("item_id").reset_index(drop=True)
    export_two_tower_model(
        model, users, items, user_columns, item_columns, str(tmp_path)
    )

    for tower, rows, columns, name in (
        (model.user_model, users, user_columns, "user_tower"),
        (model.item_model, items, item_columns, "item_tower"),
    ):
        features = {
            column: tf.constant(
                rows[column].to_numpy(),
                dtype=tf.string if rows[column].dtype == object else None,
            )
            for column in columns
        }
        serve = tf.saved_model.load(str(tmp_path / name)).signatures["serving_default"]
        np.testing.assert_allclose(
            serve(**features)["embedding"].numpy(),
            tower(features, training=False).numpy(),
            rtol=1e-6,
        )

    weights = np.load(tmp_path / "weights.npz")
    assert len(weights.files) == len(model_weight_names(model))
    vocabularies = json.loads((tmp_path / "vocabularies.json").read_text())
    # k-core vocabulary: index 0 is the unknown id, then the ids of the 2-core
    assert sorted(vocabularies["item_tower"]["item_id"][1:]) == ["a", "b"]
    assert vocabularies["item_tower"]["item_metadata_embedding"][1:] == ["a", "b", "c"]


def model_weight_names(model):
    return {v.name for v in model.variables if isinstance(v, tf.Variable)}


def test_load_vector_tables_from_the_exported_table():
    from unittest import mock

    from two_towers_model import train

    # As read back from the BigQuery parquet export: arrays, missing vectors, duplicates
    exported = pd.DataFrame(
        {
            "item_id": ["a", "b", "b", "c"],
            "item_metadata_embedding": [
                np.arange(6, dtype=np.float64),
                np.ones(6),
                np.ones(6),
                None,
            ],
            "unused": [1, 2, 2, 3],
        }
    )
    with mock.patch.object(train, "read_from_gcs", return_value=exported) as read:
        tables = train.load_vector_tables(ITEM_CONFIG, "item_vectors")

    assert read.call_args.kwargs == {
        "storage_path": train.STORAGE_PATH,
        "table_name": "item_vectors",
    }
    ids, vectors = tables["item_metadata_embedding"]
    assert ids.tolist() == ["a", "b", "c"]
    assert vectors.shape == (3, 4)
    assert vectors[0].tolist() == [0.0, 1.0, 2.0, 3.0]
    assert vectors[2].tolist() == [0.0] * 4  # missing vector -> zeros


def test_items_without_vector_get_a_zero_semantic_embedding():
    from two_towers_model.utils.layers import VectorLookupLayer

    vectors = np.array([[1.0, 2.0, 3.0, 4.0], [0.0, 0.0, 0.0, 0.0]], np.float32)
    block = VectorLookupLayer(
        embedding_size=3, ids=np.array(["has", "missing"]), vectors=vectors, input_dim=4
    ).build_sequential_layer()
    # A drifted Dense bias: without the mask, a zero vector would give this bias alone,
    # nearly constant, amplified up to x1000 by the LayerNorm
    projection = block.layers[-1].projection
    projection(tf.zeros((1, 4)))  # build
    projection.bias.assign([1e-3, 2e-3, 0.0])

    out = block(tf.constant(["has", "missing", "unknown"])).numpy()

    assert np.all(out[1] == 0) and np.all(out[2] == 0)
    assert np.allclose(out[0].mean(), 0, atol=1e-5)
    assert np.linalg.norm(out[0]) < 2 * np.sqrt(3)  # LayerNorm scale, no blow-up


def test_accidental_hits_and_temperature_change_the_loss(data):
    def loss(**options):
        tf.random.set_seed(0)
        model = TwoTowersModel(
            data=data,
            user_features_config=USER_CONFIG,
            item_features_config=ITEM_CONFIG,
            user_columns=input_columns(USER_CONFIG),
            item_columns=input_columns(ITEM_CONFIG),
            embedding_size=4,
            vector_tables={
                "item_metadata_embedding": (
                    np.array(["a", "b", "c"]),
                    np.arange(18, dtype=np.float32).reshape(3, 6),
                )
            },
            id_vocabularies=id_vocabularies(data, USER_CONFIG, ITEM_CONFIG),
            **options,
        )
        model.set_task()
        features = {
            column: tf.constant(
                data[column].to_numpy(),
                dtype=tf.string if data[column].dtype == object else None,
            )
            for column in data.columns
        }
        return float(model.compute_loss(features, training=False))

    base = loss()
    # the batch has items a, b and c twice: their other rows are accidental hits
    assert loss(remove_accidental_hits=True) != base
    assert loss(temperature=0.2) != base


def test_epoch_losses_are_means_over_the_batches(model, data):
    features = {
        column: data[column].to_numpy().astype(str)
        if data[column].dtype == object
        else data[column].to_numpy()
        for column in data.columns
    }
    dataset = tf.data.Dataset.from_tensor_slices(features).batch(2)  # 3 batches of 2
    model.compile(optimizer=tf.keras.optimizers.Adam(0.01))
    history = model.fit(dataset, validation_data=dataset, epochs=1, verbose=0).history

    batch_losses = [
        float(model.compute_loss(batch, training=False)) for batch in dataset
    ]
    assert np.isclose(history["val_epoch_loss"][0], np.mean(batch_losses), rtol=1e-5)
    # Keras' val_loss is the last batch only
    assert np.isclose(history["val_loss"][0], batch_losses[-1], rtol=1e-5)
    assert "epoch_loss" in history
