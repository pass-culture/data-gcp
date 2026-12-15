from collections import OrderedDict

import numpy as np
import pandas as pd
import tensorflow as tf
import tensorflow_recommenders as tfrs
from loguru import logger

from two_towers_model.utils.layers import (
    NumericalFeatureProcessor,
    PretainedEmbeddingLayer,
    StringEmbeddingLayer,
    TextEmbeddingLayer,
    VectorLookupLayer,
)

TEMPERATURE = 0.05
# Lower bound of a learnable temperature (CLIP clips its logit scale at 100)
LEARNABLE_TEMPERATURE_MIN = 0.01


def mixed_sampling_probability(
    frequency_probability, mixed_negative_ratio: int, item_count: int
):
    """Probability that a candidate slot holds an item under Mixed Negative Sampling:
    each batch has B in-batch candidates (drawn by item frequency) and r·B uniform
    ones (drawn among the item_count training items), so a slot is drawn by
    frequency w.p. 1 / (1 + r) and uniformly w.p. r / (1 + r). Used for the logQ
    correction of every candidate, whichever sampler drew it.

    >>> float(mixed_sampling_probability(0.5, 0, 10))
    0.5
    >>> round(float(mixed_sampling_probability(0.5, 2, 10)), 4)  # (0.5 + 2/10) / 3
    0.2333
    """
    return (frequency_probability + mixed_negative_ratio / item_count) / (
        1 + mixed_negative_ratio
    )


def block_input_columns(features_config: dict) -> dict:
    """Data column read by each block: its own name, or the "input" column of a
    "vector_lookup" block (e.g. item_id).

    >>> block_input_columns({"item_id": {"type": "string"},
    ...     "item_vector": {"type": "vector_lookup", "input": "item_id"}})
    {'item_id': 'item_id', 'item_vector': 'item_id'}
    """
    return {
        name: layer.get("input", name) if layer["type"] == "vector_lookup" else name
        for name, layer in features_config.items()
    }


class TwoTowersModel(tfrs.models.Model):
    def __init__(
        self,
        data: pd.DataFrame,
        user_features_config: OrderedDict,
        item_features_config: OrderedDict,
        user_columns: list,
        item_columns: list,
        embedding_size: int,
        vector_tables: dict = None,
        id_vocabularies: dict = None,
        temperature: float = TEMPERATURE,
        remove_accidental_hits: bool = False,
        learnable_temperature: bool = False,
        mixed_negative_ratio: int = 0,
        negative_items: pd.DataFrame = None,
    ):
        """temperature: the in-batch softmax scores are divided by it (lower = sharper).
                learnable_temperature: learn the temperature, starting from `temperature`, as
        log(temperature) clipped to [LEARNABLE_TEMPERATURE_MIN, 1] (as in CLIP); its
        epoch mean is logged as "epoch_temperature".
        remove_accidental_hits: in the in-batch softmax, ignore the other rows of the
                batch that have the same item as the positive: they are not negatives.
        mixed_negative_ratio / negative_items: Mixed Negative Sampling. Each batch of
                B rows also scores r·B items of `negative_items` (one row per training
                item: the item tower's columns and "candidate_sampling_probability", its
                training frequency), chosen by the batch's "negative_index" feature
                (shape [B, r], drawn uniformly by train.build_tf_datasets). In training,
                the logQ correction uses the mixture of both samplers
                (mixed_sampling_probability). Validation (training=False) has no logQ
                correction, whatever the ratio: serving ranks on the raw scores.
        user_columns / item_columns: the data columns each tower reads (a
                "vector_lookup" feature reads its "input" column, e.g. item_id).
                vector_tables: for each "vector_lookup" feature, (ids, vectors) of its table
                (see VectorLookupLayer), e.g. the item metadata embeddings by item_id.
                id_vocabularies: {feature: ids} vocabulary of a "string" feature instead of all
                its training values, e.g. the user and item ids of the k-core
                (train.id_vocabularies): the other ids get the unknown-id embedding."""
        super().__init__()
        self._temperature = float(temperature)
        self._remove_accidental_hits = bool(remove_accidental_hits)
        self._learnable_temperature = bool(learnable_temperature)
        self._mixed_negative_ratio = int(mixed_negative_ratio)
        if self._mixed_negative_ratio < 0:
            raise ValueError(
                f"mixed_negative_ratio must be >= 0, got {mixed_negative_ratio}"
            )
        if self._mixed_negative_ratio > 0:
            if negative_items is None:
                raise ValueError("mixed_negative_ratio > 0 needs negative_items")
            # Constant tensors (not weights): gathered by "negative_index"
            self._negative_features = {
                column: tf.constant(
                    negative_items[column].astype(str).to_numpy()
                    if negative_items[column].dtype == object
                    else negative_items[column].to_numpy()
                )
                for column in item_columns
            }
            self._negative_probability = tf.constant(
                negative_items["candidate_sampling_probability"].to_numpy(),
                dtype=tf.float32,
            )
            self._negative_item_count = len(negative_items)
        if self._learnable_temperature:
            self._log_temperature = tf.Variable(
                np.log(self._temperature),
                dtype=tf.float32,
                trainable=True,
                name="log_temperature",
            )
            self._temperature_tracker = tf.keras.metrics.Mean(name="epoch_temperature")
        # Mean of the loss over the epoch's batches, logged by Keras as "epoch_loss"
        # (training) and "val_epoch_loss" (whole validation set). Keras' own "loss" /
        # "val_loss" are the last batch's value only: TFRS returns the batch loss.
        self._loss_tracker = tf.keras.metrics.Mean(name="epoch_loss")
        vector_tables = vector_tables or {}
        self._user_feature_names = user_columns
        self._item_feature_names = item_columns
        self._item_idx = self._item_feature_names.index("item_id")
        self._user_idx = self._user_feature_names.index("user_id")

        # Define user and item models
        self.user_model = SingleTowerModel(
            data=data,
            input_embedding_layers={
                name: self.load_embedding_layer(
                    layer_type=layer["type"],
                    embedding_size=layer["embedding_size"],
                    id_dropout=layer.get("id_dropout", 0.0),
                    vector_table=vector_tables.get(name),
                    input_dim=layer.get("input_dim", 128),
                )
                for name, layer in user_features_config.items()
            },
            embedding_size=embedding_size,
            input_columns=block_input_columns(user_features_config),
            vocabularies=id_vocabularies,
        )

        self.item_model = SingleTowerModel(
            data=data,
            input_embedding_layers={
                name: self.load_embedding_layer(
                    layer_type=layer["type"],
                    embedding_size=layer["embedding_size"],
                    embedding_initialisation_weights=data[name]
                    .drop_duplicates()
                    .tolist()
                    if layer["type"] == "pretrained"
                    else None,
                    id_dropout=layer.get("id_dropout", 0.0),
                    vector_table=vector_tables.get(name),
                    input_dim=layer.get("input_dim", 128),
                )
                for name, layer in item_features_config.items()
            },
            embedding_size=embedding_size,
            input_columns=block_input_columns(item_features_config),
            vocabularies=id_vocabularies,
        )

    def set_task(self, item_dataset=None):
        self.task = tfrs.tasks.Retrieval(
            loss=tf.keras.losses.CategoricalCrossentropy(
                from_logits=True,
                reduction=tf.keras.losses.Reduction.SUM_OVER_BATCH_SIZE,
            ),
            metrics=self.get_metrics(item_dataset) if item_dataset else None,
            # A learnable temperature is applied in compute_loss instead
            temperature=None if self._learnable_temperature else self._temperature,
            remove_accidental_hits=self._remove_accidental_hits,
        )

    def get_metrics(self, item_dataset):
        index_top_k = tfrs.layers.factorized_top_k.BruteForce()

        item_embeddings = tf.concat(list(item_dataset.map(self.item_model)), axis=0)
        item_ids = tf.concat(
            list(item_dataset.map(lambda item: item[self._item_idx])), axis=0
        )

        index_top_k.index(candidates=item_embeddings, identifiers=item_ids)

        return tfrs.metrics.FactorizedTopK(candidates=index_top_k, ks=[10, 50])

    @staticmethod
    def load_embedding_layer(
        layer_type: str,
        embedding_size: int,
        embedding_initialisation_weights: pd.DataFrame = None,
        id_dropout: float = 0.0,
        vector_table: tuple = None,
        input_dim: int = 128,
    ):
        """id_dropout: share of the ids of a "string" feature sent to the unknown index
        during training (IdDropout), e.g. for user_id and item_id.
        vector_table / input_dim: (ids, vectors) and kept dimensions of a
        "vector_lookup" feature (VectorLookupLayer)."""
        if layer_type == "vector_lookup":
            if vector_table is None:
                raise ValueError(
                    "A vector_lookup feature needs its table: pass vector_tables "
                    "(train.py --item-vector-table-name)"
                )
            ids, vectors = vector_table
            return VectorLookupLayer(
                embedding_size=embedding_size,
                ids=ids,
                vectors=vectors,
                input_dim=input_dim,
            )
        embedding_layers = {
            "string": StringEmbeddingLayer(
                embedding_size=embedding_size, id_dropout=id_dropout
            ),
            "int": NumericalFeatureProcessor(output_size=embedding_size),
            "text": TextEmbeddingLayer(embedding_size=embedding_size),
            "pretrained": PretainedEmbeddingLayer(
                embedding_size=embedding_size,
                embedding_initialisation_weights=embedding_initialisation_weights,
            ),
        }
        if layer_type not in embedding_layers:
            raise ValueError(
                f"InvalidLayerType: The features config file contains an invalid layer type `{layer_type}`"
            )
        return embedding_layers[layer_type]

    def compute_loss(self, features, training=False):
        user_features = {name: features[name] for name in self._user_feature_names}
        item_features = {name: features[name] for name in self._item_feature_names}
        candidate_sampling_probability = features["candidate_sampling_probability"]
        candidate_ids = features["item_id"]

        user_embeddings = self.user_model(user_features, training=training)
        item_embeddings = self.item_model(item_features, training=training)

        if self._mixed_negative_ratio > 0:
            # The r·B uniform negatives, appended after the B positives: TFRS uses the
            # extra candidates as negatives of every row of the batch
            negative_index = tf.reshape(features["negative_index"], [-1])
            negative_features = {
                name: tf.gather(values, negative_index)
                for name, values in self._negative_features.items()
            }
            item_embeddings = tf.concat(
                [
                    item_embeddings,
                    self.item_model(negative_features, training=training),
                ],
                axis=0,
            )
            candidate_ids = tf.concat(
                [candidate_ids, negative_features["item_id"]], axis=0
            )
            candidate_sampling_probability = mixed_sampling_probability(
                tf.concat(
                    [
                        tf.cast(candidate_sampling_probability, tf.float32),
                        tf.gather(self._negative_probability, negative_index),
                    ],
                    axis=0,
                ),
                self._mixed_negative_ratio,
                self._negative_item_count,
            )

        if self._learnable_temperature:
            # TFRS divides the scores by the temperature, then applies the log-Q
            # correction: dividing the user embeddings by it is the same.
            temperature = tf.exp(
                tf.clip_by_value(
                    self._log_temperature, np.log(LEARNABLE_TEMPERATURE_MIN), 0.0
                )
            )
            user_embeddings = user_embeddings / temperature
            self._temperature_tracker.update_state(temperature)
        loss = self.task(
            query_embeddings=user_embeddings,
            candidate_embeddings=item_embeddings,
            compute_metrics=not training,
            compute_batch_metrics=not training,
            # logQ corrects the sampling bias of training only: validation scores the
            # raw similarities, as serving does
            candidate_sampling_probability=candidate_sampling_probability
            if training
            else None,
            # Item ids are only needed to remove accidental hits
            candidate_ids=candidate_ids if self._remove_accidental_hits else None,
        )
        self._loss_tracker.update_state(loss)
        return loss


class SingleTowerModel(tf.keras.models.Model):
    def __init__(
        self,
        data: pd.DataFrame,
        input_embedding_layers: dict,
        embedding_size: int,
        input_columns: dict = None,
        vocabularies: dict = None,
    ):
        """input_columns: data column read by each block (default: its name).
        vocabularies: {block: ids} vocabulary of a block instead of its training values."""
        super().__init__()

        self.data = data
        self._input_columns = dict(input_columns or {})
        vocabularies = vocabularies or {}
        self.input_embedding_layers = input_embedding_layers

        self._embedding_layers = {}
        for layer_name, layer_class in self.input_embedding_layers.items():
            if isinstance(layer_class, NumericalFeatureProcessor):
                training_data = self.data[layer_name]
            elif isinstance(layer_class, VectorLookupLayer):
                training_data = None  # the vectors come with their own table
            elif layer_name in vocabularies:
                training_data = np.asarray(vocabularies[layer_name])
            else:
                training_data = self.data[layer_name].unique()
            self._embedding_layers[layer_name] = layer_class.build_sequential_layer(
                input_data=training_data
            )

        self._dense1 = tf.keras.layers.Dense(embedding_size * 2, activation="relu")
        self._dense2 = tf.keras.layers.Dense(embedding_size)

        self._norm = tf.keras.layers.UnitNormalization(axis=-1, name="l2_normalize")

    def call(self, features: dict, training=False):
        feature_embeddings = []

        feature_embeddings = []
        for feature_name, embedding_layer in self._embedding_layers.items():
            processed = embedding_layer(
                features[self._input_columns.get(feature_name, feature_name)],
                training=training,
            )
            logger.debug(f"Processed {feature_name} embedding shape: {processed.shape}")
            feature_embeddings.append(processed)

        x = tf.concat(feature_embeddings, axis=1)
        x = self._dense1(x)
        x = self._dense2(x)
        return self._norm(x)
