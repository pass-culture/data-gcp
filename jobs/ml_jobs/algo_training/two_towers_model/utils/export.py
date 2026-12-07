"""Export every weight of a trained two-tower model, with what is needed to read it.

Written next to the MatchModel at the end of training (train.py) and logged to MLflow under
`weights/`:

- `weights.npz`: one array per model variable (embedding tables, Dense kernels and biases),
  plus the mean and variance of each `Normalization` layer (constants, not variables), keyed
  by a file-safe version of the name.
- `weights_index.json`: for each key, the original variable name, shape, dtype and whether
  it is trainable.
- `vocabularies.json`: vocabulary of each lookup layer (`StringLookup`, `TextVectorization`),
  per tower and feature, so that row k of an embedding table can be mapped back to its id or
  token. Index 0 is the out-of-vocabulary (or padding) entry.
- `input_layout.json`: per tower, the [start, end) columns of each feature in the concatenated
  input of the first Dense layer, i.e. which rows of its kernel read which feature.

Each tower is also saved as a standalone SavedModel (`export_tower`, MLflow `user_tower/` and
`item_tower/`), runnable on any input (unknown ids included) with two signatures:
`serving_default` (the tower's output) and `intermediates` (every intermediate tensor).
"""

import json
import os
import re
from typing import Dict, List, Tuple

import numpy as np
import tensorflow as tf


def _file_safe(name: str) -> str:
    return re.sub(r"[^0-9A-Za-z_.-]+", "__", name.replace(":0", ""))


def model_variables(model: tf.keras.Model) -> List[tf.Variable]:
    """`model.variables` without the lookup-table handlers that `StringLookup` and
    `TextVectorization` also list there (not variables; exported in vocabularies.json)."""
    return [v for v in model.variables if isinstance(v, tf.Variable)]


def collect_weights(model: tf.keras.Model) -> Tuple[Dict[str, np.ndarray], Dict]:
    """All variables of `model` as numpy arrays, plus an index describing each one."""
    trainable_refs = {v.ref() for v in model.trainable_variables}
    arrays, index = {}, {}
    for variable in model_variables(model):
        key = _file_safe(variable.name)
        suffix = 1
        while key in arrays:  # never overwrite a variable with a colliding name
            suffix += 1
            key = f"{_file_safe(variable.name)}__{suffix}"
        value = variable.numpy()
        arrays[key] = value
        index[key] = {
            "variable_name": variable.name,
            "shape": list(value.shape),
            "dtype": str(value.dtype),
            "trainable": variable.ref() in trainable_refs,
        }
    return arrays, index


def collect_normalization_stats(
    towers: Dict[str, tf.keras.Model],
) -> Tuple[Dict[str, np.ndarray], Dict]:
    """Mean and variance of every `Normalization` layer.

    They are passed as constructor arguments (NumericalFeatureProcessor), so Keras stores them
    as constant tensors, not variables: `model.variables` does not contain them.
    """
    arrays, index = {}, {}
    for tower_name, tower in towers.items():
        for feature, sequential in tower._embedding_layers.items():
            for layer in sequential.layers:
                if isinstance(layer, tf.keras.layers.Normalization):
                    for stat in ("mean", "variance"):
                        key = _file_safe(f"{tower_name}_{feature}_normalization_{stat}")
                        value = np.asarray(getattr(layer, stat))
                        arrays[key] = value
                        index[key] = {
                            "variable_name": f"{layer.name}/{stat} (constant)",
                            "shape": list(value.shape),
                            "dtype": str(value.dtype),
                            "trainable": False,
                        }
    return arrays, index


def collect_vocabularies(
    towers: Dict[str, tf.keras.Model],
) -> Dict[str, Dict[str, List]]:
    """Vocabulary of every lookup layer, per tower and per input feature."""
    vocabularies = {}
    for tower_name, tower in towers.items():
        vocabularies[tower_name] = {}
        for feature, sequential in tower._embedding_layers.items():
            for layer in sequential.layers:
                if hasattr(layer, "get_vocabulary"):
                    vocabularies[tower_name][feature] = [
                        token.decode() if isinstance(token, bytes) else str(token)
                        for token in layer.get_vocabulary()
                    ]
                    break
    return vocabularies


def input_layout(features_config: Dict[str, Dict]) -> List[Dict]:
    """Columns [start, end) of each feature in the concatenated input of the first Dense layer.

    SingleTowerModel concatenates the encoder outputs in the order of the feature config, and
    each encoder outputs `embedding_size` columns.
    """
    layout, start = [], 0
    for feature, layer in features_config.items():
        width = int(layer["embedding_size"])
        layout.append(
            {
                "feature": feature,
                "type": layer["type"],
                "start": start,
                "end": start + width,
            }
        )
        start += width
    return layout


def export_weights(
    two_tower_model,
    user_features_config: Dict[str, Dict],
    item_features_config: Dict[str, Dict],
    output_dir: str,
) -> str:
    """Write weights.npz, weights_index.json, vocabularies.json and input_layout.json."""
    os.makedirs(output_dir, exist_ok=True)

    towers = {
        "user_tower": two_tower_model.user_model,
        "item_tower": two_tower_model.item_model,
    }
    arrays, index = collect_weights(two_tower_model)
    norm_arrays, norm_index = collect_normalization_stats(towers)
    arrays.update(norm_arrays)
    index.update(norm_index)
    np.savez(os.path.join(output_dir, "weights.npz"), **arrays)

    files = {
        "weights_index.json": index,
        "vocabularies.json": collect_vocabularies(towers),
        "input_layout.json": {
            "user_tower": input_layout(user_features_config),
            "item_tower": input_layout(item_features_config),
        },
    }
    for file_name, content in files.items():
        with open(os.path.join(output_dir, file_name), "w") as f:
            json.dump(content, f, indent=2)
    return output_dir


# ----------------------------------------------------------------------------------------
# Towers as standalone SavedModels
# ----------------------------------------------------------------------------------------

STRING_FEATURE_TYPES = ("string", "text", "pretrained")


def tower_input_signature(features_config: Dict[str, Dict]) -> Dict[str, tf.TensorSpec]:
    """One 1-D tensor per feature, with the dtype it has after preprocess.py:
    strings for ids, categories and texts; int64 for numerics (`astype("int")`)."""
    return {
        feature: tf.TensorSpec(
            shape=(None,),
            dtype=tf.string if layer["type"] in STRING_FEATURE_TYPES else tf.int64,
            name=feature,
        )
        for feature, layer in features_config.items()
    }


def tower_intermediates(tower: tf.keras.Model, features: Dict[str, tf.Tensor]) -> Dict:
    """Forward pass of a SingleTowerModel that keeps every intermediate tensor.

    Returned keys (B = batch size):
    - `<feature>__indices`: output of the lookup (`StringLookup`: (B,) index, 0 = unknown;
      `TextVectorization`: (B, L) token ids, 0 = padding, 1 = unknown);
    - `<feature>__encoding`: output of the feature encoder, (B, embedding_size of the feature);
    - `concat`: input of Dense 1, columns as in input_layout.json;
    - `dense_1_preactivation` (A1, before ReLU), `dense_1_output` (H1);
    - `dense_2_output` (Z, before L2 normalization), `z_norm` (||Z|| per row);
    - `output` (U = Z / ||Z||), identical to the tower's output.
    """
    out, encodings = {}, []
    for feature, sequential in tower._embedding_layers.items():
        # The encoder is called as a whole, exactly as in SingleTowerModel.call (Sequential
        # also reshapes 1-D numeric inputs to (B, 1) before Normalization).
        x = sequential(features[feature], training=False)
        lookup = sequential.layers[0]
        if hasattr(lookup, "get_vocabulary"):
            out[f"{feature}__indices"] = lookup(features[feature])
        out[f"{feature}__encoding"] = x
        encodings.append(x)
    concat = tf.concat(encodings, axis=1)
    dense_1 = tower._dense1
    a1 = tf.matmul(concat, dense_1.kernel) + dense_1.bias
    h1 = tf.nn.relu(a1)
    z = tower._dense2(h1)
    out.update(
        concat=concat,
        dense_1_preactivation=a1,
        dense_1_output=h1,
        dense_2_output=z,
        z_norm=tf.norm(z, axis=1),
        output=tower._norm(z),
    )
    return out


class TowerExport(tf.Module):
    """Standalone version of one tower: preprocessing (lookups, text vectorization,
    normalization) and weights included, no Python code or training data needed to run it.

    Signatures:
    - `serving_default`: {"embedding": (B, e)}, the tower's output;
    - `intermediates`: every intermediate tensor (see `tower_intermediates`).
    """

    def __init__(self, tower: tf.keras.Model, features_config: Dict[str, Dict]):
        super().__init__()
        self.tower = tower
        signature = [tower_input_signature(features_config)]
        self.serve = tf.function(
            lambda features: {"embedding": self.tower(features, training=False)},
            input_signature=signature,
        )
        self.intermediates = tf.function(
            lambda features: tower_intermediates(self.tower, features),
            input_signature=signature,
        )


def export_tower(
    tower: tf.keras.Model, features_config: Dict[str, Dict], output_dir: str
) -> str:
    """Save one tower as a SavedModel, plus `tower_config.json` (features, input dtypes,
    input layout of Dense 1)."""
    module = TowerExport(tower, features_config)
    tf.saved_model.save(
        module,
        output_dir,
        signatures={
            "serving_default": module.serve,
            "intermediates": module.intermediates,
        },
    )
    signature = tower_input_signature(features_config)
    with open(os.path.join(output_dir, "tower_config.json"), "w") as f:
        json.dump(
            {
                "features": features_config,
                "input_dtypes": {k: v.dtype.name for k, v in signature.items()},
                "input_layout": input_layout(features_config),
            },
            f,
            indent=2,
        )
    return output_dir
