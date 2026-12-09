import os
from collections import OrderedDict

os.environ["TF_USE_LEGACY_KERAS"] = "1"

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import pytest  # noqa: E402
import tensorflow as tf  # noqa: E402

from two_towers_model import train as train_module  # noqa: E402
from two_towers_model.models.two_towers_model import TwoTowersModel  # noqa: E402
from two_towers_model.preprocess import needed_columns  # noqa: E402
from two_towers_model.train import (  # noqa: E402
    compute_candidate_sampling_probabilities,
    convert_df_to_tensor_dict,
    input_columns,
    load_vector_tables,
)
from two_towers_model.utils.export import (  # noqa: E402
    build_manifest,
    collect_weights,
    export_tower,
    tower_input_signature,
)
from two_towers_model.utils.layers import (  # noqa: E402
    VectorEmbeddingLayer,
    VectorLookupLayer,
)

RNG = np.random.default_rng(0)
ITEMS = np.array(["a", "b", "c"])
VECTORS = RNG.normal(size=(3, 5)).astype(np.float32)

USER_CONFIG = OrderedDict([("user_id", {"type": "string", "embedding_size": 4})])
ITEM_CONFIG = OrderedDict(
    [
        ("item_id", {"type": "string", "embedding_size": 4}),
        (
            "item_vector",
            {
                "type": "vector_lookup",
                "input": "item_id",
                "embedding_size": 3,
                "input_dim": 4,
            },
        ),
    ]
)


def make_data():
    # no vector column: the vectors come from the table
    return pd.DataFrame(
        {
            "user_id": ["u1", "u2", "u3", "u1"],
            "item_id": ["a", "b", "c", "b"],
        }
    ).pipe(compute_candidate_sampling_probabilities)


def make_model(data):
    return TwoTowersModel(
        data=data,
        user_features_config=USER_CONFIG,
        item_features_config=ITEM_CONFIG,
        user_columns=input_columns(USER_CONFIG),
        item_columns=input_columns(ITEM_CONFIG),
        embedding_size=3,
        remove_accidental_hits=True,
        bidirectional_loss=True,
        loss_lambda=0.75,
        vector_tables={"item_vector": (ITEMS, VECTORS)},
    )


def test_lookup_matches_the_per_row_block_and_zeros_unknown_ids():
    lookup = VectorLookupLayer(3, ITEMS, VECTORS, input_dim=4).build_sequential_layer(
        name="v"
    )
    per_row = VectorEmbeddingLayer(3, input_dim=4).build_sequential_layer(name="w")
    per_row(tf.constant(VECTORS))  # build
    lookup(tf.constant(["a"]))  # build
    # same projection and LayerNorm weights
    for source, target in zip(per_row.layers[-2:], lookup.layers[-2:]):
        target.set_weights(source.get_weights())
    np.testing.assert_allclose(
        lookup(tf.constant(["b", "a"])).numpy(),
        per_row(tf.constant(VECTORS[[1, 0]])).numpy(),
        rtol=1e-5,
        atol=1e-6,
    )
    # unknown id: zero vector, as a missing per-row vector
    np.testing.assert_allclose(
        lookup(tf.constant(["zzz"])).numpy(),
        per_row(tf.constant(np.zeros((1, 5), np.float32))).numpy(),
        atol=1e-6,
    )
    table = [layer for layer in lookup.layers if layer.name == "v_vectors"][0]
    assert not table.trainable
    assert table.get_weights()[0].shape == (4, 4)  # 3 items + unknown, input_dim 4


def test_lookup_rejects_duplicate_ids_and_short_vectors():
    with pytest.raises(ValueError):
        VectorLookupLayer(3, np.array(["a", "a"]), VECTORS[:2]).build_sequential_layer()
    with pytest.raises(ValueError):
        VectorLookupLayer(3, ITEMS, VECTORS, input_dim=8).build_sequential_layer()


def test_model_with_lookup_trains_exports_and_is_described(tmp_path):
    data = make_data()
    model = make_model(data)
    model.set_task()
    model.compile(optimizer=tf.keras.optimizers.Adam(0.01))
    dataset = tf.data.Dataset.from_tensor_slices(convert_df_to_tensor_dict(data)).batch(
        2
    )
    history = model.fit(dataset, validation_data=dataset, epochs=2, verbose=0).history
    assert np.isfinite(history["epoch_loss"]).all()

    # the frozen table does not move
    table = [v for v in model.item_model.variables if "item_vector_vectors" in v.name][
        0
    ]
    np.testing.assert_allclose(table.numpy()[1:], VECTORS[:, :4])

    # exported item tower: item_id is the only input
    assert set(tower_input_signature(ITEM_CONFIG)) == {"item_id"}
    features = {"item_id": tf.constant(["a", "c", "zzz"])}
    expected = model.item_model(features).numpy()
    path = str(tmp_path / "item_tower")
    export_tower(model.item_model, ITEM_CONFIG, path)
    reloaded = tf.saved_model.load(path)
    out = reloaded.signatures["serving_default"](**features)
    np.testing.assert_allclose(list(out.values())[0].numpy(), expected, rtol=1e-5)
    assert reloaded.signatures["intermediates"](**features)[
        "item_vector__encoding"
    ].shape == (3, 3)

    blocks = {
        b["feature"]: b
        for b in build_manifest(model, USER_CONFIG, ITEM_CONFIG)["towers"][
            "item_tower"
        ]["blocks"]
    }
    encoder = blocks["item_vector"]["encoder"]
    assert encoder["kind"] == "vector_lookup_projection"
    assert encoder["input"] == "item_id"
    assert encoder["table_size"] == 4 and encoder["input_dim"] == 4
    assert encoder["output_norm"] == "layernorm"

    # weights.npz: the frozen table is indexed, not copied
    arrays, index = collect_weights(model)
    table_keys = [
        k for k, v in index.items() if "item_vector_vectors" in v["variable_name"]
    ]
    assert table_keys and all(k not in arrays for k in table_keys)
    assert all(index[k]["exported"] is False for k in table_keys)


def test_load_vector_tables(monkeypatch):
    table = pd.DataFrame(
        {"item_id": ["a", "b"], "item_vector": [np.arange(6.0), np.array([])]}
    )
    calls = []
    monkeypatch.setattr(
        train_module,
        "read_from_gcs",
        lambda storage_path, table_name, columns=None: calls.append(columns)
        or table[columns],
    )
    tables = load_vector_tables(ITEM_CONFIG, "item_vectors")
    ids, vectors = tables["item_vector"]
    assert ids.tolist() == ["a", "b"]
    np.testing.assert_allclose(vectors, [[0, 1, 2, 3], [0, 0, 0, 0]])
    assert calls == [["item_id", "item_vector"]]
    assert load_vector_tables(USER_CONFIG, None) == {}
    with pytest.raises(ValueError):
        load_vector_tables(ITEM_CONFIG, None)


def test_columns_of_a_config_with_lookup():
    assert input_columns(ITEM_CONFIG) == ["item_id"]
    available = ["item_id", "item_vector", "min_price", "user_id"]
    assert needed_columns([dict(ITEM_CONFIG)], available) == ["item_id", "user_id"]
