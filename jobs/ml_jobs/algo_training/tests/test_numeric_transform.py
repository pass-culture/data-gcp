import os
from collections import OrderedDict

os.environ["TF_USE_LEGACY_KERAS"] = "1"

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import pytest  # noqa: E402
import tensorflow as tf  # noqa: E402

from two_towers_model.models.two_towers_model import TwoTowersModel  # noqa: E402
from two_towers_model.utils.export import export_tower, model_variables  # noqa: E402
from two_towers_model.utils.layers import (  # noqa: E402
    NumericalFeatureProcessor,
    ShiftedLog,
)


def test_shifted_log_values():
    x = tf.constant([[0.0], [4.0], [-3.0], [400.0]])
    np.testing.assert_allclose(
        ShiftedLog()(x).numpy().ravel(), np.log1p([0, 4, 0, 400]), rtol=1e-6
    )
    np.testing.assert_allclose(
        ShiftedLog(shift=20.0, scale=5.0)(x).numpy().ravel(),
        np.log((np.array([0, 4, 0, 400]) + 20.0) / 5.0),
        rtol=1e-6,
    )


def test_shifted_log_has_no_weights_and_rejects_non_positive_parameters():
    layer = ShiftedLog(shift=3.0, scale=2.0)
    layer(tf.constant([[1.0]]))
    assert layer.weights == []
    assert layer.get_config()["shift"] == 3.0
    with pytest.raises(ValueError):
        ShiftedLog(shift=0.0)
    with pytest.raises(ValueError):
        ShiftedLog(scale=-1.0)


@pytest.mark.parametrize(
    "transform,shift,scale",
    [(None, 1.0, 1.0), ("log1p", 1.0, 1.0), ("log1p", 20.0, 1.0), ("log1p", 20.0, 7.0)],
)
def test_processor_normalizes_the_transformed_values(transform, shift, scale):
    data = np.array([0, 0, 2, 4, 100])
    seq = NumericalFeatureProcessor(
        output_size=1, transform=transform, log1p_shift=shift, log1p_scale=scale
    ).build_sequential_layer(data, name="t_booking_cnt")
    norm = next(
        layer
        for layer in seq.layers
        if isinstance(layer, tf.keras.layers.Normalization)
    )
    expected = data if transform is None else np.log((data + shift) / scale)
    seq(tf.constant(data.reshape(-1, 1)))
    np.testing.assert_allclose(
        float(norm.mean.numpy().ravel()[0]), expected.mean(), rtol=1e-5
    )
    assert any(isinstance(layer, ShiftedLog) for layer in seq.layers) == (
        transform is not None
    )


def test_scale_does_not_change_the_standardized_input():
    data = np.array([0, 0, 2, 4, 100])
    outputs = []
    for scale in (1.0, 37.0):
        seq = NumericalFeatureProcessor(
            output_size=1, transform="log1p", log1p_shift=2.0, log1p_scale=scale
        ).build_sequential_layer(data)
        norm = next(
            lay for lay in seq.layers if isinstance(lay, tf.keras.layers.Normalization)
        )
        log = next(lay for lay in seq.layers if isinstance(lay, ShiftedLog))
        outputs.append(norm(log(tf.constant(data.reshape(-1, 1)))).numpy())
    np.testing.assert_allclose(outputs[0], outputs[1], rtol=1e-5, atol=1e-6)


def test_unknown_transform_is_rejected():
    for transform in ("sqrt", "log1p_learnable"):
        with pytest.raises(ValueError, match="Unknown numeric transform"):
            NumericalFeatureProcessor(
                output_size=1, transform=transform
            ).build_sequential_layer(np.array([1, 2]))


def test_log_tower_is_exported_and_reloads(tmp_path):
    user_config = OrderedDict(
        [
            ("user_id", {"type": "string", "embedding_size": 4}),
            (
                "booking_cnt",
                {
                    "type": "int",
                    "embedding_size": 1,
                    "transform": "log1p",
                    "log1p_shift": 3,
                },
            ),
        ]
    )
    item_config = OrderedDict([("item_id", {"type": "string", "embedding_size": 4})])
    data = pd.DataFrame(
        {
            "user_id": ["u1", "u2", "u3", "u1"],
            "booking_cnt": [1, 5, 0, 1],
            "item_id": ["a", "b", "c", "b"],
        }
    )
    model = TwoTowersModel(
        data=data,
        user_features_config=user_config,
        item_features_config=item_config,
        user_columns=list(user_config),
        item_columns=list(item_config),
        embedding_size=3,
    )
    inputs = {
        "user_id": tf.constant(data.user_id.values),
        "booking_cnt": tf.constant(data.booking_cnt.values.astype(np.int64)),
    }
    expected = model.user_model(inputs).numpy()
    model.item_model({"item_id": tf.constant(data.item_id.values)})
    assert not any(
        "log1p" in v.name for v in model_variables(model)
    )  # nothing to learn
    path = str(tmp_path / "user_tower")
    export_tower(model.user_model, user_config, path)
    reloaded = tf.saved_model.load(path)
    out = reloaded.signatures["serving_default"](**inputs)
    np.testing.assert_allclose(list(out.values())[0].numpy(), expected, rtol=1e-5)
