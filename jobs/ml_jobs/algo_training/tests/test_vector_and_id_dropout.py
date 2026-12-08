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
from two_towers_model.utils.export import build_manifest  # noqa: E402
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


def test_vector_block_slices_normalises_and_projects():
    block = VectorEmbeddingLayer(embedding_size=3, input_dim=2).build_sequential_layer(
        name="v"
    )
    x = tf.constant([[3.0, 4.0, 100.0], [6.0, 8.0, -5.0], [0.0, 0.0, 1.0]])
    out = block(x).numpy()
    assert out.shape == (3, 3)
    np.testing.assert_allclose(np.linalg.norm(out[:2], axis=1), 1.0, rtol=1e-5)
    # same first 2 dims up to scale -> same output: slice then input L2
    np.testing.assert_allclose(out[0], out[1], rtol=1e-5)
    # Dense input is the sliced dimension
    dense = [
        layer for layer in block.layers if isinstance(layer, tf.keras.layers.Dense)
    ]
    assert dense[0].kernel.shape == (2, 3)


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
    assert vector["input_l2"] and vector["output_l2"]
    assert blocks["item_vector"]["weights"]["kernel"] is not None
    assert manifest["task"]["remove_accidental_hits"] is True


def test_accidental_hits_change_the_loss():
    # Rows 1 and 3 share item "b": with removal, each is no longer a negative of the other.
    data = make_data()
    features = convert_df_to_tensor_dict(data)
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
