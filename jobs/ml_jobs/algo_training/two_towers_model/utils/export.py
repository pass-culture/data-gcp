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
- `model_manifest.json`: a self-description of the model (schema MANIFEST_SCHEMA_VERSION), built
  from the live model: per tower its input blocks (encoder kind, settings, the keys of their
  weights in weights.npz), its layers after the concatenation, the loss task, and the run's
  training settings and provenance. Readers (the two-tower diagnostic app) use it instead of
  guessing from variable names. Best effort: a failure to build it never fails the export.

Each tower is also saved as a standalone SavedModel (`export_tower`, MLflow `user_tower/` and
`item_tower/`), runnable on any input (unknown ids included) with two signatures:
`serving_default` (the tower's output) and `intermediates` (every intermediate tensor).
"""

import json
import os
import re
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
import tensorflow as tf
from loguru import logger

# Bump on any change a reader must know about (renamed field, new meaning of a field).
MANIFEST_SCHEMA_VERSION = 1


def _file_safe(name: str) -> str:
    return re.sub(r"[^0-9A-Za-z_.-]+", "__", name.replace(":0", ""))


def model_variables(model: tf.keras.Model) -> List[tf.Variable]:
    """`model.variables` without the lookup-table handlers that `StringLookup` and
    `TextVectorization` also list there (not variables; exported in vocabularies.json)."""
    return [v for v in model.variables if isinstance(v, tf.Variable)]


def variable_keys(model: tf.keras.Model) -> List[Tuple[tf.Variable, str]]:
    """Each variable of `model` with its key in weights.npz (file-safe name, suffixed when two
    names collide). Shared by collect_weights and the manifest, so keys always match."""
    keys, out = set(), []
    for variable in model_variables(model):
        key = _file_safe(variable.name)
        suffix = 1
        while key in keys:  # never overwrite a variable with a colliding name
            suffix += 1
            key = f"{_file_safe(variable.name)}__{suffix}"
        keys.add(key)
        out.append((variable, key))
    return out


def collect_weights(model: tf.keras.Model) -> Tuple[Dict[str, np.ndarray], Dict]:
    """All variables of `model` as numpy arrays, plus an index describing each one."""
    trainable_refs = {v.ref() for v in model.trainable_variables}
    arrays, index = {}, {}
    for variable, key in variable_keys(model):
        trainable = variable.ref() in trainable_refs
        index[key] = {
            "variable_name": variable.name,
            "shape": list(variable.shape),
            "dtype": variable.dtype.name,
            "trainable": trainable,
        }
        if is_vector_table(variable, trainable):
            # Frozen table of a vector_lookup block (e.g. 1.4M x 128 item vectors): not
            # copied into weights.npz, it is the exported item vector table itself.
            index[key]["exported"] = False
            continue
        arrays[key] = variable.numpy()
    return arrays, index


def is_vector_table(variable: tf.Variable, trainable: bool) -> bool:
    """Whether a variable is the frozen table of a vector_lookup block."""
    return not trainable and "_vectors/" in variable.name


def normalization_key(tower_name: str, feature: str, stat: str) -> str:
    """Key of a Normalization mean / variance in weights.npz."""
    return _file_safe(f"{tower_name}_{feature}_normalization_{stat}")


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
                        key = normalization_key(tower_name, feature, stat)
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
        block = {
            "feature": feature,
            "type": layer["type"],
            "start": start,
            "end": start + width,
        }
        if layer["type"] == "vector_lookup":
            block["input"] = layer.get("input", feature)
        layout.append(block)
        start += width
    return layout


# ----------------------------------------------------------------------------------------
# Model manifest
# ----------------------------------------------------------------------------------------


def _layer_kinds(sequential: tf.keras.Sequential) -> Dict[str, Any]:
    """The encoder's layers by role (lookup, text, embedding, pooling, log, normalization,
    dense...), found by class so the manifest follows the code, not the layer names.
    Every role holds one layer, except "l2": the list of L2 normalisations, in order."""
    from two_towers_model.utils.layers import IdDropout, ShiftedLog, SliceFirst

    roles: Dict[str, Any] = {}
    l2_layers: List[tf.keras.layers.Layer] = []
    for layer in sequential.layers:
        if isinstance(layer, tf.keras.layers.StringLookup):
            roles["lookup"] = layer
        elif isinstance(layer, tf.keras.layers.TextVectorization):
            roles["text"] = layer
        elif isinstance(layer, tf.keras.layers.Embedding):
            roles["embedding"] = layer
        elif isinstance(layer, tf.keras.layers.GlobalAveragePooling1D):
            roles["pooling"] = layer
        elif isinstance(layer, ShiftedLog):
            roles["log"] = layer
        elif isinstance(layer, IdDropout):
            roles["id_dropout"] = layer
        elif isinstance(layer, SliceFirst):
            roles["slice"] = layer
        elif isinstance(layer, tf.keras.layers.UnitNormalization):
            l2_layers.append(layer)
        elif isinstance(layer, tf.keras.layers.LayerNormalization):
            roles["layernorm"] = layer
        elif isinstance(layer, tf.keras.layers.Normalization):
            roles["normalization"] = layer
        elif isinstance(layer, tf.keras.layers.Dense):
            roles["dense"] = layer
        else:
            roles.setdefault("unknown", layer)
    if l2_layers:
        roles["l2"] = l2_layers
    return roles


def _block_manifest(
    tower_name: str,
    block: Dict,
    sequential: tf.keras.Sequential,
    keys: Dict,
) -> Dict:
    """One input block: encoder kind, its settings and the keys of its weights."""
    roles = _layer_kinds(sequential)
    feature = block["feature"]
    out = {**block, "dims": block["end"] - block["start"], "weights": {}}
    vocab_layer = roles.get("lookup") or roles.get("text")
    if vocab_layer is not None:
        out["vocab_size"] = len(vocab_layer.get_vocabulary())
    embedding = roles.get("embedding")
    if embedding is not None:
        out["weights"]["embedding"] = keys.get(embedding.embeddings.ref())
    if "text" in roles:
        mask_zero = bool(getattr(embedding, "mask_zero", False))
        out["encoder"] = {
            "kind": "text_mean",
            "max_tokens": roles["text"].get_config().get("max_tokens"),
            "mask_zero": mask_zero,
            "padding_included": not mask_zero,
            "pooling": type(roles.get("pooling")).__name__,
        }
    elif "slice" in roles:
        dense = roles.get("dense")
        out["encoder"] = {
            "kind": "vector_projection",
            "input_dim": roles["slice"].size,
            "input_l2": len(roles.get("l2", [])) >= 1,
            "output_norm": "layernorm"
            if "layernorm" in roles
            else ("l2" if len(roles.get("l2", [])) >= 2 else None),
            "units": int(dense.get_config()["units"]) if dense is not None else None,
        }
        if dense is not None:
            out["weights"]["kernel"] = keys.get(dense.kernel.ref())
            out["weights"]["bias"] = keys.get(dense.bias.ref())
        if "layernorm" in roles:
            out["weights"]["layernorm_gamma"] = keys.get(roles["layernorm"].gamma.ref())
            out["weights"]["layernorm_beta"] = keys.get(roles["layernorm"].beta.ref())
    elif "lookup" in roles and embedding is not None and "dense" in roles:
        dense = roles["dense"]
        out["encoder"] = {
            "kind": "vector_lookup_projection",
            "input": block.get("input"),
            "table_size": int(embedding.input_dim),
            "input_dim": int(embedding.output_dim),
            "input_l2": len(roles.get("l2", [])) >= 1,
            "output_norm": "layernorm"
            if "layernorm" in roles
            else ("l2" if len(roles.get("l2", [])) >= 2 else None),
            "units": int(dense.get_config()["units"]),
        }
        out["weights"]["kernel"] = keys.get(dense.kernel.ref())
        out["weights"]["bias"] = keys.get(dense.bias.ref())
        if "layernorm" in roles:
            out["weights"]["layernorm_gamma"] = keys.get(roles["layernorm"].gamma.ref())
            out["weights"]["layernorm_beta"] = keys.get(roles["layernorm"].beta.ref())
    elif "lookup" in roles and embedding is not None:
        out["encoder"] = {
            "kind": "lookup" if embedding.trainable else "pretrained_lookup",
            "trainable": bool(embedding.trainable),
            "id_dropout": roles["id_dropout"].rate if "id_dropout" in roles else 0.0,
        }
    elif "normalization" in roles:
        log = roles.get("log")
        out["encoder"] = {
            "kind": "numeric_affine",
            "transform": None if log is None else "log1p",
            "log1p_shift": None if log is None else log.shift,
            "log1p_scale": None if log is None else log.scale,
        }
        out["weights"].update(
            {
                "normalization_mean": normalization_key(tower_name, feature, "mean"),
                "normalization_variance": normalization_key(
                    tower_name, feature, "variance"
                ),
            }
        )
        dense = roles.get("dense")
        if dense is not None:
            out["weights"]["slope"] = keys.get(dense.kernel.ref())
            out["weights"]["intercept"] = keys.get(dense.bias.ref())
    else:
        out["encoder"] = {
            "kind": "unknown",
            "layers": [type(layer).__name__ for layer in sequential.layers],
        }
    return out


def _dense_manifest(
    layer: tf.keras.layers.Dense, keys: Dict, shared: bool = False
) -> Dict:
    """shared: the same layer (same weights keys) ends both towers."""
    config = layer.get_config()
    return {
        "name": layer.name,
        "kind": "dense",
        "shared": shared,
        "units": int(config["units"]),
        "activation": config.get("activation", "linear"),
        "weights": {
            "kernel": keys.get(layer.kernel.ref()),
            "bias": keys.get(layer.bias.ref()) if layer.bias is not None else None,
        },
    }


def _task_manifest(two_tower_model) -> Dict:
    task = getattr(two_tower_model, "task", None)
    loss = getattr(task, "_loss", None)
    return {
        "loss": "in_batch_softmax",
        "loss_class": type(loss).__name__ if loss is not None else None,
        "temperature": getattr(task, "_temperature", None),
        "logq": True,
        "candidate_probability": "share of training rows per item id",
        "remove_accidental_hits": bool(getattr(task, "_remove_accidental_hits", False)),
        "bidirectional": bool(getattr(two_tower_model, "_bidirectional_loss", False)),
        "item_logq_beta": getattr(two_tower_model, "_item_logq_beta", 1.0),
        "user_weight_power": getattr(two_tower_model, "_user_weight_power", 0.0),
        "share_last_dense": getattr(two_tower_model, "_share_last_dense", False),
        "loss_lambda": getattr(two_tower_model, "_loss_lambda", None)
        if getattr(two_tower_model, "_bidirectional_loss", False)
        else None,
        "user_logq_beta": getattr(two_tower_model, "_user_logq_beta", None)
        if getattr(two_tower_model, "_bidirectional_loss", False)
        else None,
        "num_hard_negatives": getattr(task, "_num_hard_negatives", None),
    }


def build_manifest(
    two_tower_model,
    user_features_config: Dict[str, Dict],
    item_features_config: Dict[str, Dict],
    run_metadata: Optional[Dict] = None,
) -> Dict:
    """Self-description of the trained model (see the module docstring), from the live model.

    `run_metadata` (optional): `training` settings and `provenance` of the run, as dicts.
    """
    keys = {variable.ref(): key for variable, key in variable_keys(two_tower_model)}
    towers = {
        "user_tower": (two_tower_model.user_model, user_features_config),
        "item_tower": (two_tower_model.item_model, item_features_config),
    }
    manifest = {"schema_version": MANIFEST_SCHEMA_VERSION, "towers": {}}
    for tower_name, (tower, features_config) in towers.items():
        layout = input_layout(features_config)
        manifest["towers"][tower_name] = {
            # The id feature of the tower, if it has one (a user tower can be built
            # from features only)
            "id_feature": next(
                (
                    b["feature"]
                    for b in layout
                    if b["feature"] in ("user_id", "item_id")
                ),
                None,
            ),
            "blocks": [
                _block_manifest(
                    tower_name, block, tower._embedding_layers[block["feature"]], keys
                )
                for block in layout
            ],
            "layers": [
                _dense_manifest(tower._dense1, keys),
                _dense_manifest(
                    tower._dense2,
                    keys,
                    shared=two_tower_model.user_model._dense2
                    is two_tower_model.item_model._dense2,
                ),
            ],
            "output": "l2",
        }
    manifest["task"] = _task_manifest(two_tower_model)
    run_metadata = run_metadata or {}
    manifest["training"] = run_metadata.get("training", {})
    manifest["provenance"] = run_metadata.get("provenance", {})
    return manifest


def export_weights(
    two_tower_model,
    user_features_config: Dict[str, Dict],
    item_features_config: Dict[str, Dict],
    output_dir: str,
    run_metadata: Optional[Dict] = None,
) -> str:
    """Write weights.npz, weights_index.json, vocabularies.json, input_layout.json and
    model_manifest.json (best effort)."""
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
    try:
        manifest = build_manifest(
            two_tower_model, user_features_config, item_features_config, run_metadata
        )
        with open(os.path.join(output_dir, "model_manifest.json"), "w") as f:
            json.dump(manifest, f, indent=2, default=str)
    except Exception as e:  # noqa: BLE001 - never fail the export for the manifest
        logger.warning(f"model_manifest.json not written: {e}")
    return output_dir


# ----------------------------------------------------------------------------------------
# Towers as standalone SavedModels
# ----------------------------------------------------------------------------------------

STRING_FEATURE_TYPES = ("string", "text", "pretrained")


def tower_input_signature(features_config: Dict[str, Dict]) -> Dict[str, tf.TensorSpec]:
    """One tensor per feature, with the dtype it has after preprocess.py: 1-D strings
    for ids, categories and texts; 1-D int64 for numerics (`astype("int")`); 2-D float32
    for vectors (precomputed embeddings, one row per example, any length >= input_dim).
    """
    specs = {
        feature: _feature_spec(feature, layer)
        for feature, layer in features_config.items()
        if layer["type"] != "vector_lookup"
    }
    # a vector_lookup block reads its "input" column (e.g. item_id), a string id
    for feature, layer in features_config.items():
        if layer["type"] == "vector_lookup":
            column = layer.get("input", feature)
            specs.setdefault(
                column, tf.TensorSpec(shape=(None,), dtype=tf.string, name=column)
            )
    return specs


def _feature_spec(feature: str, layer: Dict) -> tf.TensorSpec:
    if layer["type"] == "vector":
        return tf.TensorSpec(shape=(None, None), dtype=tf.float32, name=feature)
    dtype = tf.string if layer["type"] in STRING_FEATURE_TYPES else tf.int64
    return tf.TensorSpec(shape=(None,), dtype=dtype, name=feature)


def tower_intermediates(tower: tf.keras.Model, features: Dict[str, tf.Tensor]) -> Dict:
    """Forward pass of a SingleTowerModel that keeps every intermediate tensor.

    Returned keys (B = batch size):
    - `<feature>__indices`: output of the lookup (`StringLookup`: (B,) index, 0 = unknown;
      `TextVectorization`: (B, L) token ids, 0 = padding, 1 = unknown);
    - `<feature>__encoding`: output of the feature encoder, (B, embedding_size of the feature);
    - `concat`: input of Dense 1, columns as in input_layout.json;
    - `dense_1_preactivation` (A1, before ReLU), `dense_1_output` (H1);
    - `dense_2_output` (Z, before L2 normalization), `z_norm` (||Z|| per row);
    - `output` (U = Z / ||Z||), identical to the tower's output;
    - generic aliases by layer position, matching `layers` in model_manifest.json:
      `layer_1_preactivation`, `layer_1_output`, `layer_2_output`.
    """
    out, encodings = {}, []
    for feature, sequential in tower._embedding_layers.items():
        # The encoder is called as a whole, exactly as in SingleTowerModel.call (Sequential
        # also reshapes 1-D numeric inputs to (B, 1) before Normalization).
        inputs = features[tower._input_columns.get(feature, feature)]
        x = sequential(inputs, training=False)
        lookup = sequential.layers[0]
        if hasattr(lookup, "get_vocabulary"):
            out[f"{feature}__indices"] = lookup(inputs)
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
        layer_1_preactivation=a1,
        layer_1_output=h1,
        layer_2_output=z,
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
