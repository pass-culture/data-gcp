import json
import os
from collections import OrderedDict

os.environ["TF_USE_LEGACY_KERAS"] = "1"

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import pytest  # noqa: E402
import tensorflow as tf  # noqa: E402

from two_towers_model.models.two_towers_model import TwoTowersModel  # noqa: E402
from two_towers_model.utils.export import (  # noqa: E402
    MANIFEST_SCHEMA_VERSION,
    export_tower,
    export_weights,
    input_layout,
    model_variables,
)

USER_CONFIG = OrderedDict(
    [
        ("user_id", {"type": "string", "embedding_size": 4}),
        ("booking_cnt", {"type": "int", "embedding_size": 1}),
    ]
)
ITEM_CONFIG = OrderedDict(
    [
        ("item_id", {"type": "string", "embedding_size": 4}),
        ("item_names", {"type": "text", "embedding_size": 2}),
    ]
)


@pytest.fixture(scope="module")
def model_and_data():
    data = pd.DataFrame(
        {
            "user_id": ["u1", "u2", "u3", "u1"],
            "booking_cnt": [1, 5, 0, 1],
            "item_id": ["a", "b", "c", "b"],
            "item_names": ["le petit prince", "dune", "la peste", "dune"],
        }
    )
    model = TwoTowersModel(
        data=data,
        user_features_config=USER_CONFIG,
        item_features_config=ITEM_CONFIG,
        user_columns=list(USER_CONFIG),
        item_columns=list(ITEM_CONFIG),
        embedding_size=3,
    )
    # Build the variables with one forward pass
    model.user_model({c: tf.constant(data[c].values) for c in USER_CONFIG})
    model.item_model({c: tf.constant(data[c].values) for c in ITEM_CONFIG})
    return model, data


def test_input_layout_columns():
    assert input_layout(USER_CONFIG) == [
        {"feature": "user_id", "type": "string", "start": 0, "end": 4},
        {"feature": "booking_cnt", "type": "int", "start": 4, "end": 5},
    ]


def test_layers_have_explicit_names(model_and_data):
    model, _ = model_and_data
    names = [v.name for v in model_variables(model)]
    assert any("user_tower_user_id_embedding" in n for n in names)
    assert any("item_tower_item_names_embedding" in n for n in names)
    assert any("user_tower_dense_1" in n for n in names)
    assert any("user_tower_booking_cnt_dense" in n for n in names)


def test_export_weights_files(model_and_data, tmp_path):
    model, _ = model_and_data
    export_weights(model, USER_CONFIG, ITEM_CONFIG, str(tmp_path))

    weights = np.load(tmp_path / "weights.npz")
    index = json.loads((tmp_path / "weights_index.json").read_text())
    vocabularies = json.loads((tmp_path / "vocabularies.json").read_text())
    layout = json.loads((tmp_path / "input_layout.json").read_text())

    # One array per variable + mean and variance of the single Normalization layer
    assert set(weights.files) == set(index)
    assert len(index) == len(model_variables(model)) + 2
    for key, meta in index.items():
        assert list(weights[key].shape) == meta["shape"]

    # Biases are exported
    assert any(m["variable_name"].endswith("bias:0") for m in index.values())

    # Normalization statistics (constants) are exported, with the values computed on the data
    mean = weights["user_tower_booking_cnt_normalization_mean"]
    variance = weights["user_tower_booking_cnt_normalization_variance"]
    assert mean.item() == pytest.approx(np.mean([1, 5, 0, 1]))
    assert variance.item() == pytest.approx(np.var([1, 5, 0, 1]))
    assert not index["user_tower_booking_cnt_normalization_mean"]["trainable"]

    # User id table: |vocabulary| rows (index 0 = out of vocabulary) x embedding size
    user_vocab = vocabularies["user_tower"]["user_id"]
    assert user_vocab[0] == "[UNK]" and set(user_vocab[1:]) == {"u1", "u2", "u3"}
    (table_key,) = [
        k
        for k, m in index.items()
        if "user_tower_user_id_embedding" in m["variable_name"]
    ]
    assert weights[table_key].shape == (len(user_vocab), 4)

    # The layout covers exactly the input of the first Dense layer
    (kernel_key,) = [
        k
        for k, m in index.items()
        if "user_tower_dense_1" in m["variable_name"] and "kernel" in m["variable_name"]
    ]
    assert weights[kernel_key].shape[0] == layout["user_tower"][-1]["end"]


def _inputs(data, config):
    return {
        c: tf.constant(
            data[c].values.astype(str if config[c]["type"] != "int" else np.int64)
        )
        for c in config
    }


@pytest.mark.parametrize(
    "tower_attr,config", [("user_model", USER_CONFIG), ("item_model", ITEM_CONFIG)]
)
def test_export_tower_reloads_standalone(model_and_data, tmp_path, tower_attr, config):
    model, data = model_and_data
    tower = getattr(model, tower_attr)
    path = str(tmp_path / tower_attr)
    export_tower(tower, config, path)

    loaded = tf.saved_model.load(path)  # no Python model code, no training data
    inputs = _inputs(data, config)

    # Same vectors as the in-memory tower
    expected = tower(inputs, training=False).numpy()
    served = loaded.signatures["serving_default"](**inputs)["embedding"].numpy()
    np.testing.assert_allclose(served, expected, rtol=1e-5, atol=1e-6)

    # Intermediates are consistent with the forward pass and the input layout
    inter = loaded.signatures["intermediates"](**inputs)
    layout = json.loads((tmp_path / tower_attr / "tower_config.json").read_text())[
        "input_layout"
    ]
    assert inter["concat"].shape[1] == layout[-1]["end"]
    np.testing.assert_allclose(
        inter["dense_1_output"].numpy(),
        np.maximum(inter["dense_1_preactivation"].numpy(), 0),
        atol=1e-6,
    )
    np.testing.assert_allclose(inter["output"].numpy(), expected, rtol=1e-5, atol=1e-6)
    np.testing.assert_allclose(
        inter["z_norm"].numpy(),
        np.linalg.norm(inter["dense_2_output"].numpy(), axis=1),
        rtol=1e-5,
    )


def test_exported_tower_encodes_unknown_id(model_and_data, tmp_path):
    model, data = model_and_data
    path = str(tmp_path / "user_tower")
    export_tower(model.user_model, USER_CONFIG, path)
    loaded = tf.saved_model.load(path)

    inputs = {
        "user_id": tf.constant(["never_seen_user"]),
        "booking_cnt": tf.constant([3], dtype=tf.int64),
    }
    inter = loaded.signatures["intermediates"](**inputs)
    assert inter["user_id__indices"].numpy().tolist() == [0]  # unknown id -> row 0
    assert inter["output"].shape == (1, 3)


def _manifest(model, tmp_path, **kwargs):
    export_weights(model, USER_CONFIG, ITEM_CONFIG, str(tmp_path), **kwargs)
    return json.loads((tmp_path / "model_manifest.json").read_text())


def test_manifest_describes_blocks_layers_and_weight_keys(model_and_data, tmp_path):
    model, _ = model_and_data
    manifest = _manifest(model, tmp_path)
    weights = np.load(tmp_path / "weights.npz")
    layout = json.loads((tmp_path / "input_layout.json").read_text())

    assert manifest["schema_version"] == MANIFEST_SCHEMA_VERSION
    user = manifest["towers"]["user_tower"]
    assert user["id_feature"] == "user_id"
    # blocks follow the input layout, with an encoder kind for each type
    assert [b["feature"] for b in user["blocks"]] == [
        b["feature"] for b in layout["user_tower"]
    ]
    kinds = {
        b["feature"]: b["encoder"]["kind"]
        for t in manifest["towers"].values()
        for b in t["blocks"]
    }
    assert kinds == {
        "user_id": "lookup",
        "booking_cnt": "numeric_affine",
        "item_id": "lookup",
        "item_names": "text_mean",
    }
    text = manifest["towers"]["item_tower"]["blocks"][1]["encoder"]
    assert text["padding_included"] is True
    # every weight key of the manifest exists in weights.npz
    for tower in manifest["towers"].values():
        for block in tower["blocks"]:
            for key in block["weights"].values():
                assert key in weights.files
        for layer in tower["layers"]:
            assert layer["weights"]["kernel"] in weights.files
            assert layer["weights"]["bias"] in weights.files
    # today's network: Dense (ReLU) -> Dense (linear) -> L2
    assert [(lay["kind"], lay["activation"]) for lay in user["layers"]] == [
        ("dense", "relu"),
        ("dense", "linear"),
    ]
    assert user["output"] == "l2"


def test_manifest_task_and_run_metadata(model_and_data, tmp_path):
    model, _ = model_and_data
    model.set_task()
    meta = {
        "training": {"batch_size": 2048},
        "provenance": {
            "training_data_uri": "gs://bucket/run/recommendation_training_data"
        },
    }
    manifest = _manifest(model, tmp_path, run_metadata=meta)
    assert manifest["task"]["temperature"] == pytest.approx(0.05)
    assert manifest["task"]["remove_accidental_hits"] is False
    assert manifest["training"]["batch_size"] == 2048
    assert manifest["provenance"]["training_data_uri"].endswith(
        "recommendation_training_data"
    )


def test_manifest_records_the_log_transform(tmp_path):
    user_config = OrderedDict(
        [
            ("user_id", {"type": "string", "embedding_size": 4}),
            (
                "booking_cnt",
                {
                    "type": "int",
                    "embedding_size": 1,
                    "transform": "log1p",
                    "log1p_shift": 20,
                },
            ),
        ]
    )
    data = pd.DataFrame(
        {
            "user_id": ["u1", "u2"],
            "booking_cnt": [1, 5],
            "item_id": ["a", "b"],
            "item_names": ["x", "y"],
        }
    )
    model = TwoTowersModel(
        data=data,
        user_features_config=user_config,
        item_features_config=ITEM_CONFIG,
        user_columns=list(user_config),
        item_columns=list(ITEM_CONFIG),
        embedding_size=3,
    )
    model.user_model({c: tf.constant(data[c].values) for c in user_config})
    model.item_model({c: tf.constant(data[c].values) for c in ITEM_CONFIG})
    export_weights(model, user_config, ITEM_CONFIG, str(tmp_path))
    manifest = json.loads((tmp_path / "model_manifest.json").read_text())
    block = manifest["towers"]["user_tower"]["blocks"][1]
    assert block["encoder"]["transform"] == "log1p"
    assert block["encoder"]["log1p_shift"] == 20.0
    assert block["encoder"]["log1p_scale"] == 1.0
    # fixed transform: nothing learned, only the normalization and Dense(1) weights
    assert set(block["weights"]) == {
        "normalization_mean",
        "normalization_variance",
        "slope",
        "intercept",
    }


def test_manifest_failure_never_breaks_the_export(
    model_and_data, tmp_path, monkeypatch
):
    import two_towers_model.utils.export as export_module

    def boom(*args, **kwargs):
        raise RuntimeError("manifest bug")

    model, _ = model_and_data
    monkeypatch.setattr(export_module, "build_manifest", boom)
    export_weights(model, USER_CONFIG, ITEM_CONFIG, str(tmp_path))
    assert (tmp_path / "weights.npz").exists()
    assert (tmp_path / "input_layout.json").exists()
    assert not (tmp_path / "model_manifest.json").exists()
