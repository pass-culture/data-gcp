"""Export of a trained two-tower model, next to the MatchModel (final embeddings):

- `user_tower/`, `item_tower/`: each tower as a SavedModel. Its `serving_default`
  signature takes the tower's data columns (one 1-D tensor each) and returns the
  L2-normalised embedding, so that new users / items can be embedded.
  Load with `tf.saved_model.load(path).signatures["serving_default"]`.
- `weights.npz`: every weight of the model, by variable name (lookup tables
  excluded: their ids are in vocabularies.json).
- `vocabularies.json`: vocabulary of each lookup layer of each tower, by feature;
  index i of a lookup is row i of the embedding that follows it, index 0 being the
  unknown id (out of vocabulary, e.g. outside the k-core).
"""

import json
import os

import numpy as np
import pandas as pd
import tensorflow as tf
from loguru import logger


def column_specs(data: pd.DataFrame, columns: list[str]) -> dict:
    """Input signature of a tower: one 1-D tensor per data column, strings for text
    columns and the column's own dtype otherwise (as train.convert_df_to_tensor_dict).

    >>> data = pd.DataFrame({"item_id": ["a"], "price": [1], "score": [0.5]})
    >>> {name: spec.dtype.name for name, spec in column_specs(data, ["item_id", "price", "score"]).items()}
    {'item_id': 'string', 'price': 'int64', 'score': 'float64'}
    """
    return {
        column: tf.TensorSpec(
            shape=(None,),
            dtype=tf.string
            if data[column].dtype == "object"
            else tf.as_dtype(data[column].dtype),
            name=column,
        )
        for column in columns
    }


def export_tower(
    tower: tf.keras.Model, data: pd.DataFrame, columns: list[str], path: str
) -> None:
    """Saves a tower as a SavedModel with a serving signature on `columns`."""
    specs = column_specs(data, columns)

    @tf.function(input_signature=[specs])
    def serve(features):
        return {"embedding": tower(features, training=False)}

    module = tf.Module()
    module.tower = tower
    module.serve = serve
    tf.saved_model.save(module, path, signatures={"serving_default": serve})
    logger.info(f"Tower exported to {path}")


def model_weights(model: tf.keras.Model) -> dict[str, np.ndarray]:
    """Every weight of the model by variable name. Lookup tables are not variables;
    the accumulators of the metrics (e.g. the epoch-mean trackers' "total" and
    "count", same names in each tracker) are training state, not weights."""
    metric_variables = {id(v) for metric in model.metrics for v in metric.variables}
    weights = {}
    for variable in model.variables:
        if not isinstance(variable, tf.Variable) or id(variable) in metric_variables:
            continue
        name = variable.name.removesuffix(":0")
        if name in weights:
            raise ValueError(f"Duplicate variable name {name}")
        weights[name] = variable.numpy()
    return weights


def tower_vocabularies(tower) -> dict[str, list[str]]:
    """Vocabulary of each lookup layer of a tower (SingleTowerModel), by feature."""
    vocabularies = {}
    for feature, block in tower._embedding_layers.items():
        for layer in getattr(block, "layers", []):
            if hasattr(layer, "get_vocabulary"):
                vocabularies[feature] = [
                    token.decode() if isinstance(token, bytes) else str(token)
                    for token in layer.get_vocabulary()
                ]
                break
    return vocabularies


def export_two_tower_model(
    model,
    train_user_data: pd.DataFrame,
    train_item_data: pd.DataFrame,
    user_columns: list[str],
    item_columns: list[str],
    path: str,
) -> None:
    """Writes user_tower/, item_tower/, weights.npz and vocabularies.json to `path`."""
    os.makedirs(path, exist_ok=True)
    export_tower(
        model.user_model,
        train_user_data,
        user_columns,
        os.path.join(path, "user_tower"),
    )
    export_tower(
        model.item_model,
        train_item_data,
        item_columns,
        os.path.join(path, "item_tower"),
    )
    weights = model_weights(model)
    np.savez(os.path.join(path, "weights.npz"), **weights)
    logger.info(f"{len(weights)} weight arrays saved to {path}/weights.npz")
    with open(os.path.join(path, "vocabularies.json"), "w") as file:
        json.dump(
            {
                "user_tower": tower_vocabularies(model.user_model),
                "item_tower": tower_vocabularies(model.item_model),
            },
            file,
        )
