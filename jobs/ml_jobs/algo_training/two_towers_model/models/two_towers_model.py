from collections import OrderedDict

import pandas as pd
import tensorflow as tf
import tensorflow_recommenders as tfrs
from loguru import logger

from two_towers_model.utils.layers import (
    NumericalFeatureProcessor,
    PretainedEmbeddingLayer,
    PretrainedLookupLayer,
    StringEmbeddingLayer,
    TextEmbeddingLayer,
)

TEMPERATURE = 0.05


def get_input_features(layers_config: dict) -> dict[str, str]:
    """Maps each feature to the data column it reads, `input_feature` or its own name."""
    return {
        name: layer.get("input_feature", name) for name, layer in layers_config.items()
    }


def get_input_columns(layers_config: dict) -> list[str]:
    """Data columns read by a tower, in config order and without duplicates."""
    return list(dict.fromkeys(get_input_features(layers_config).values()))


class TwoTowersModel(tfrs.models.Model):
    def __init__(
        self,
        data: pd.DataFrame,
        user_features_config: OrderedDict,
        item_features_config: OrderedDict,
        user_columns: list,
        item_columns: list,
        embedding_size: int,
        pretrained_vectors: dict[str, dict] | None = None,
        temperature: float = TEMPERATURE,
        remove_accidental_hits: bool = False,
    ):
        super().__init__()
        pretrained_vectors = pretrained_vectors or {}
        self._user_feature_names = user_columns
        self._item_feature_names = item_columns
        self._item_idx = self._item_feature_names.index("item_id")
        self._user_idx = self._user_feature_names.index("user_id")
        self._temperature = temperature
        self._remove_accidental_hits = remove_accidental_hits
        # Keras' "loss" / "val_loss" are the last batch's loss only (TFRS returns the
        # batch loss): "epoch_loss" / "val_epoch_loss" are the means over the epoch.
        self._epoch_loss = tf.keras.metrics.Mean(name="epoch_loss")

        # Define user and item models
        self.user_model = SingleTowerModel(
            data=data,
            input_embedding_layers={
                name: self.load_embedding_layer(
                    layer=layer, pretrained_vectors=pretrained_vectors.get(name)
                )
                for name, layer in user_features_config.items()
            },
            embedding_size=embedding_size,
            input_features=get_input_features(user_features_config),
        )

        self.item_model = SingleTowerModel(
            data=data,
            input_embedding_layers={
                name: self.load_embedding_layer(
                    layer=layer,
                    embedding_initialisation_weights=data[name]
                    .drop_duplicates()
                    .tolist()
                    if layer["type"] == "pretrained"
                    else None,
                    pretrained_vectors=pretrained_vectors.get(name),
                )
                for name, layer in item_features_config.items()
            },
            embedding_size=embedding_size,
            input_features=get_input_features(item_features_config),
        )

    def set_task(self, item_dataset=None):
        self.task = tfrs.tasks.Retrieval(
            loss=tf.keras.losses.CategoricalCrossentropy(
                from_logits=True,
                reduction=tf.keras.losses.Reduction.SUM_OVER_BATCH_SIZE,
            ),
            metrics=self.get_metrics(item_dataset) if item_dataset else None,
            temperature=self._temperature,
            remove_accidental_hits=self._remove_accidental_hits,
        )

    @property
    def metrics(self):
        # Listed here so that Keras resets the epoch mean and logs it (train and val_)
        return super().metrics + [self._epoch_loss]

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
        layer: dict,
        embedding_initialisation_weights: pd.DataFrame = None,
        pretrained_vectors: dict | None = None,
    ):
        layer_type, embedding_size = layer["type"], layer["embedding_size"]
        if layer_type == "string":
            return StringEmbeddingLayer(embedding_size=embedding_size)
        if layer_type == "int":
            return NumericalFeatureProcessor(output_size=embedding_size)
        if layer_type == "text":
            return TextEmbeddingLayer(embedding_size=embedding_size)
        if layer_type == "pretrained":
            return PretainedEmbeddingLayer(
                embedding_size=embedding_size,
                embedding_initialisation_weights=embedding_initialisation_weights,
            )
        if layer_type == "pretrained_lookup":
            return PretrainedLookupLayer(
                embedding_size=embedding_size,
                projection_size=layer["projection_size"],
                vectors=pretrained_vectors or {},
            )
        raise ValueError(
            f"InvalidLayerType: The features config file contains an invalid layer type `{layer_type}`"
        )

    def compute_loss(self, features, training=False):
        user_features = {name: features[name] for name in self._user_feature_names}
        item_features = {name: features[name] for name in self._item_feature_names}
        candidate_sampling_probability = features["candidate_sampling_probability"]

        user_embeddings = self.user_model(user_features, training=training)
        item_embeddings = self.item_model(item_features, training=training)

        loss = self.task(
            query_embeddings=user_embeddings,
            candidate_embeddings=item_embeddings,
            compute_metrics=not training,
            compute_batch_metrics=not training,
            candidate_sampling_probability=candidate_sampling_probability,
            candidate_ids=features["item_id"] if self._remove_accidental_hits else None,
        )
        self._epoch_loss.update_state(loss)
        return loss


class SingleTowerModel(tf.keras.models.Model):
    def __init__(
        self,
        data: pd.DataFrame,
        input_embedding_layers: dict,
        embedding_size: int,
        input_features: dict[str, str] | None = None,
    ):
        super().__init__()

        self.data = data
        self.input_embedding_layers = input_embedding_layers
        self.input_features = input_features or {
            name: name for name in input_embedding_layers
        }

        self._embedding_layers = {}
        for layer_name, layer_class in self.input_embedding_layers.items():
            column = self.input_features[layer_name]
            if isinstance(layer_class, NumericalFeatureProcessor):
                training_data = self.data[column]
            else:
                training_data = self.data[column].unique()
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
            processed = embedding_layer(features[self.input_features[feature_name]])
            logger.debug(f"Processed {feature_name} embedding shape: {processed.shape}")
            feature_embeddings.append(processed)

        x = tf.concat(feature_embeddings, axis=1)
        x = self._dense1(x)
        x = self._dense2(x)
        return self._norm(x)
