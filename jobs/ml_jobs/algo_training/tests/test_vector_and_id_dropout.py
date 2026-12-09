import os
from collections import OrderedDict

os.environ["TF_USE_LEGACY_KERAS"] = "1"

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import pytest  # noqa: E402
import tensorflow as tf  # noqa: E402

from two_towers_model.models.two_towers_model import TwoTowersModel  # noqa: E402
from two_towers_model.preprocess import fill_missing_vectors  # noqa: E402
from two_towers_model.train import convert_df_to_tensor_dict  # noqa: E402
from two_towers_model.utils.export import build_manifest, export_tower  # noqa: E402
from two_towers_model.utils.layers import (  # noqa: E402
    IdDropout,
    SliceFirst,
    VectorEmbeddingLayer,
)

USER_CONFIG = OrderedDict(
    [("user_id", {"type": "string", "embedding_size": 4, "id_dropout": 0.5})]
)
ITEM_CONFIG = OrderedDict(
    [
        ("item_id", {"type": "string", "embedding_size": 4, "id_dropout": 0.5}),
        (
            "item_vector",
            {"type": "vector", "embedding_size": 3, "input_dim": 2},
        ),
    ]
)


def make_data():
    return pd.DataFrame(
        {
            "user_id": ["u1", "u2", "u3", "u1"],
            "item_id": ["a", "b", "c", "b"],
            "item_vector": [
                np.array([3.0, 4.0, 9.0]),
                np.array([1.0, 0.0, 9.0]),
                np.array([0.0, 0.0, 0.0]),
                np.array([1.0, 0.0, 9.0]),
            ],
            "candidate_sampling_probability": np.float32([0.25, 0.5, 0.25, 0.5]),
        }
    )


def make_model(data, remove_accidental_hits=False):
    return TwoTowersModel(
        data=data,
        user_features_config=USER_CONFIG,
        item_features_config=ITEM_CONFIG,
        user_columns=list(USER_CONFIG),
        item_columns=list(ITEM_CONFIG),
        embedding_size=3,
        remove_accidental_hits=remove_accidental_hits,
    )


def test_slice_first_keeps_leading_dims_and_rejects_short_vectors():
    x = tf.constant([[1.0, 2.0, 3.0]])
    np.testing.assert_allclose(SliceFirst(2)(x).numpy(), [[1.0, 2.0]])
    with pytest.raises(ValueError):
        SliceFirst(4)(x)


def vector_block(output_norm="layernorm", embedding_size=3):
    return VectorEmbeddingLayer(
        embedding_size=embedding_size, input_dim=2, output_norm=output_norm
    ).build_sequential_layer(name="v")


def test_vector_block_slices_normalises_and_projects():
    block = vector_block()  # default output: LayerNorm
    x = tf.constant([[3.0, 4.0, 100.0], [6.0, 8.0, -5.0], [0.0, 0.0, 1.0]])
    out = block(x).numpy()
    assert out.shape == (3, 3)
    # same first 2 dims up to scale -> same output: slice then input L2
    np.testing.assert_allclose(out[0], out[1], rtol=1e-5)
    # Dense input is the sliced dimension
    dense = [
        layer for layer in block.layers if isinstance(layer, tf.keras.layers.Dense)
    ]
    assert dense[0].kernel.shape == (2, 3)
    assert any(
        isinstance(layer, tf.keras.layers.LayerNormalization) for layer in block.layers
    )


def test_vector_block_output_norms():
    x = tf.constant(np.random.default_rng(0).normal(size=(16, 5)), dtype=tf.float32)
    # LayerNorm: each row centred, unit variance (gain 1, offset 0 at init):
    # coordinates around 1 whatever the embedding size
    out = vector_block("layernorm", embedding_size=64)(x).numpy()
    np.testing.assert_allclose(out.mean(axis=1), 0.0, atol=1e-5)
    np.testing.assert_allclose(out.std(axis=1), 1.0, rtol=1e-2)
    # L2: unit norm, coordinates around 1 / sqrt(64)
    out = vector_block("l2", embedding_size=64)(x).numpy()
    np.testing.assert_allclose(np.linalg.norm(out, axis=1), 1.0, rtol=1e-5)
    # None: linear projection only
    block = vector_block(None)
    assert [type(layer).__name__ for layer in block.layers][-1] == "Dense"
    with pytest.raises(ValueError):
        vector_block("relu")


def test_id_dropout_only_in_training():
    ids = tf.constant([[1], [2], [3], [4]] * 250, dtype=tf.int64)
    layer = IdDropout(0.5)
    np.testing.assert_array_equal(layer(ids, training=False).numpy(), ids.numpy())
    dropped = layer(ids, training=True).numpy()
    share = (dropped == 0).mean()
    assert 0.4 < share < 0.6
    kept = dropped != 0
    np.testing.assert_array_equal(dropped[kept], ids.numpy()[kept])


def test_tower_with_vector_and_id_dropout_trains_and_is_described():
    data = make_data()
    model = make_model(data, remove_accidental_hits=True)
    model.set_task()
    model.compile(optimizer=tf.keras.optimizers.Adam(0.01))
    features = convert_df_to_tensor_dict(data)
    assert features["item_vector"].shape == (4, 3)
    assert features["item_vector"].dtype == np.float32
    dataset = tf.data.Dataset.from_tensor_slices(features).batch(4)
    history = model.fit(dataset, epochs=2, verbose=0)
    assert np.isfinite(history.history["loss"]).all()

    # inference is deterministic (no id dropout)
    user_inputs = {"user_id": tf.constant(data.user_id.values)}
    np.testing.assert_allclose(
        model.user_model(user_inputs).numpy(), model.user_model(user_inputs).numpy()
    )

    manifest = build_manifest(model, USER_CONFIG, ITEM_CONFIG)
    blocks = {b["feature"]: b for b in manifest["towers"]["item_tower"]["blocks"]}
    assert blocks["item_id"]["encoder"]["id_dropout"] == 0.5
    vector = blocks["item_vector"]["encoder"]
    assert vector["kind"] == "vector_projection"
    assert vector["input_dim"] == 2
    assert vector["input_l2"]
    assert vector["output_norm"] == "layernorm"
    assert blocks["item_vector"]["weights"]["layernorm_gamma"] is not None
    assert blocks["item_vector"]["weights"]["kernel"] is not None
    assert manifest["task"]["remove_accidental_hits"] is True


def test_accidental_hits_change_the_loss():
    # Rows 1 and 3 share item "b": with removal, each is no longer a negative of the other.
    data = make_data()
    features = convert_df_to_tensor_dict(data)
    tf.random.set_seed(0)  # deterministic init: the masked term must not vanish
    model = make_model(data)
    losses = {}
    for remove in (False, True):  # same weights, only the task option changes
        model._remove_accidental_hits = remove
        model.set_task()
        losses[remove] = float(model.compute_loss(features, training=False))
    assert losses[True] < losses[False]


def test_fill_missing_vectors():
    filled = fill_missing_vectors(pd.Series([np.array([1.0, 2.0]), None, []]), 2)
    np.testing.assert_allclose(np.stack(filled.to_numpy()), [[1, 2], [0, 0], [0, 0]])


def test_exported_item_tower_takes_float_vectors(tmp_path):
    data = make_data()
    model = make_model(data)
    features = convert_df_to_tensor_dict(data[list(ITEM_CONFIG)])
    expected = model.item_model(features).numpy()
    path = str(tmp_path / "item_tower")
    export_tower(model.item_model, ITEM_CONFIG, path)

    reloaded = tf.saved_model.load(path)
    inputs = {name: tf.constant(value) for name, value in features.items()}
    out = reloaded.signatures["serving_default"](**inputs)
    np.testing.assert_allclose(list(out.values())[0].numpy(), expected, rtol=1e-5)
    intermediates = reloaded.signatures["intermediates"](**inputs)
    assert intermediates["item_vector__encoding"].shape == (4, 3)
