from collections import OrderedDict

import pandas as pd
import tensorflow as tf
import tensorflow_recommenders as tfrs
from loguru import logger

from two_towers_model.utils.layers import (
    NumericalFeatureProcessor,
    PretainedEmbeddingLayer,
    StringEmbeddingLayer,
    TextEmbeddingLayer,
    VectorEmbeddingLayer,
    VectorLookupLayer,
)

TEMPERATURE = 0.05


def item_to_user_loss(
    user_embeddings: tf.Tensor,
    item_embeddings: tf.Tensor,
    user_sampling_probability: tf.Tensor,
    temperature: float,
    loss: tf.keras.losses.Loss,
    user_ids: tf.Tensor = None,
    user_logq_beta: float = 1.0,
    sample_weight: tf.Tensor = None,
) -> tf.Tensor:
    """Item -> user direction of the in-batch softmax (L_i->u, by column of S).

    With S = U V^T / temperature, row k of S^T is item i_k scored against the B users
    of the batch; the true user of row k is the positive. The user log-Q correction
    -user_logq_beta * log p(user) is subtracted from each candidate user's score, and,
    when user_ids are given, other rows of the same user are masked (accidental hits).
    Same steps and order as tfrs.tasks.Retrieval for the user -> item direction.
    """
    scores = tf.linalg.matmul(item_embeddings, user_embeddings, transpose_b=True)
    scores = scores / temperature
    scores = scores - user_logq_beta * tf.math.log(
        tf.clip_by_value(user_sampling_probability, 1e-6, 1.0)
    )
    labels = tf.eye(tf.shape(scores)[0], tf.shape(scores)[1])
    if user_ids is not None:
        scores = tfrs.layers.loss.RemoveAccidentalHits()(labels, scores, user_ids)
    # sample_weight: weight of row k (its user), as in the user -> item direction
    return loss(y_true=labels, y_pred=scores, sample_weight=sample_weight)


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
        remove_accidental_hits: bool = False,
        bidirectional_loss: bool = False,
        user_logq_beta: float = 1.0,
        item_logq_beta: float = 1.0,
        loss_lambda: float = 0.5,
        vector_tables: dict = None,
        user_weight_power: float = 0.0,
        share_last_dense: bool = False,
    ):
        """share_last_dense: both towers end with the same Dense(embedding_size) layer
        (one kernel and bias, trained by both towers), so user and item embeddings are
        projected into the output space by the same map; each tower keeps its own
        Dense(2 * embedding_size, relu) before it.
        vector_tables: for each "vector_lookup" feature, (ids, vectors) of its table
        (see VectorLookupLayer), e.g. the item metadata embeddings by item_id.
        user_weight_power: recorded for the manifest; the weights themselves come with
        the data, as a "sample_weight" column (train.user_sample_weights), used by both
        directions of the loss when present.
        user_columns / item_columns: the data columns each tower reads (a
        "vector_lookup" feature reads its "input" column, e.g. item_id).
        remove_accidental_hits: in the in-batch softmax, ignore the other rows of the
        batch that have the same item (user -> item) or the same user (item -> user) as
        the positive: they are not negatives.
        item_logq_beta: weight beta_i of the item log-Q correction of L_u->i,
        -beta_i * log p(item) on each candidate item (column of S); 1 = TFRS default.
        bidirectional_loss: CLIP-style loss,
        L = loss_lambda * L_u->i + (1 - loss_lambda) * L_i->u, where L_i->u is the
        cross-entropy of each item over the users of the batch, with the user log-Q
        correction -user_logq_beta * log p(user) (see item_to_user_loss).
        loss_lambda: weight of the retrieval direction (user -> item), in [0.5, 1]."""
        if not 0.5 <= loss_lambda <= 1.0:
            raise ValueError(f"loss_lambda must be in [0.5, 1], got {loss_lambda}")
        super().__init__()
        self._remove_accidental_hits = remove_accidental_hits
        self._bidirectional_loss = bidirectional_loss
        self._user_logq_beta = float(user_logq_beta)
        self._item_logq_beta = float(item_logq_beta)
        self._loss_lambda = float(loss_lambda)
        self._user_weight_power = float(user_weight_power)
        self._share_last_dense = bool(share_last_dense)
        self._user_feature_names = user_columns
        self._item_feature_names = item_columns
        self._item_idx = self._item_feature_names.index("item_id")
        # Loss of each direction, logged per epoch ("user_to_item_loss",
        # "val_user_to_item_loss", ...): the total is their weighted sum.
        self._user_to_item_tracker = tf.keras.metrics.Mean(name="user_to_item_loss")
        self._item_to_user_tracker = tf.keras.metrics.Mean(name="item_to_user_loss")
        # Mean of the total loss over the epoch's batches: Keras' "loss" / "val_loss"
        # are the last batch's value only (TFRS returns the batch loss).
        self._loss_tracker = tf.keras.metrics.Mean(name="epoch_loss")

        vector_tables = vector_tables or {}
        # One layer object passed to both towers: Keras tracks it once (one kernel, one
        # bias in model.variables) and both towers' gradients update it.
        shared_dense = (
            tf.keras.layers.Dense(embedding_size, name="shared_dense_2")
            if self._share_last_dense
            else None
        )

        # Define user and item models
        self.user_model = SingleTowerModel(
            data=data,
            input_embedding_layers={
                name: self.load_embedding_layer(
                    layer_type=layer["type"],
                    embedding_size=layer["embedding_size"],
                    transform=layer.get("transform"),
                    log1p_shift=layer.get("log1p_shift", 1.0),
                    log1p_scale=layer.get("log1p_scale", 1.0),
                    input_dim=layer.get("input_dim", 128),
                    id_dropout=layer.get("id_dropout", 0.0),
                    output_norm=layer.get("output_norm", "layernorm"),
                    vector_table=vector_tables.get(name),
                )
                for name, layer in user_features_config.items()
            },
            input_columns=block_input_columns(user_features_config),
            embedding_size=embedding_size,
            output_dense=shared_dense,
            name="user_tower",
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
                    transform=layer.get("transform"),
                    log1p_shift=layer.get("log1p_shift", 1.0),
                    log1p_scale=layer.get("log1p_scale", 1.0),
                    input_dim=layer.get("input_dim", 128),
                    id_dropout=layer.get("id_dropout", 0.0),
                    output_norm=layer.get("output_norm", "layernorm"),
                    vector_table=vector_tables.get(name),
                )
                for name, layer in item_features_config.items()
            },
            input_columns=block_input_columns(item_features_config),
            embedding_size=embedding_size,
            output_dense=shared_dense,
            name="item_tower",
        )

    def set_task(self, item_dataset=None):
        self.task = tfrs.tasks.Retrieval(
            loss=tf.keras.losses.CategoricalCrossentropy(
                from_logits=True,
                reduction=tf.keras.losses.Reduction.SUM_OVER_BATCH_SIZE,
            ),
            metrics=self.get_metrics(item_dataset) if item_dataset else None,
            temperature=TEMPERATURE,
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
        transform: str = None,
        log1p_shift: float = 1.0,
        log1p_scale: float = 1.0,
        input_dim: int = 128,
        id_dropout: float = 0.0,
        output_norm: str = "layernorm",
        vector_table: tuple = None,
    ):
        """id_dropout: share of a "string" feature's values sent to the unknown index
        during training (IdDropout), e.g. for user_id and item_id.
        output_norm: normalisation after the projection of a "vector" feature:
        "layernorm" (default), "l2" or None (see VectorEmbeddingLayer).
        input_dim: leading dimensions kept by a "vector" feature (precomputed
        embedding, see VectorEmbeddingLayer).
        transform: optional numeric transform of an "int" feature (see
        NumericalFeatureProcessor): None or "log1p", t(x) = ln((x + log1p_shift) / log1p_scale),
        fixed (config keys "log1p_shift", "log1p_scale", default 1 and 1 = log1p)."""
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
                output_norm=output_norm,
            )
        embedding_layers = {
            "string": StringEmbeddingLayer(
                embedding_size=embedding_size, id_dropout=id_dropout
            ),
            "int": NumericalFeatureProcessor(
                output_size=embedding_size,
                transform=transform,
                log1p_shift=log1p_shift,
                log1p_scale=log1p_scale,
            ),
            "text": TextEmbeddingLayer(embedding_size=embedding_size),
            "vector": VectorEmbeddingLayer(
                embedding_size=embedding_size,
                input_dim=input_dim,
                output_norm=output_norm,
            ),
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
        # TFRS subtracts log(p); p ** beta_i gives -beta_i * log(p).
        candidate_sampling_probability = features["candidate_sampling_probability"]
        if self._item_logq_beta != 1.0:
            candidate_sampling_probability = tf.pow(
                candidate_sampling_probability, self._item_logq_beta
            )

        # weight of each row's user (training data with user_weight_power), else None
        sample_weight = features.get("sample_weight")

        user_embeddings = self.user_model(user_features, training=training)
        item_embeddings = self.item_model(item_features, training=training)

        user_to_item_loss = self.task(
            query_embeddings=user_embeddings,
            candidate_embeddings=item_embeddings,
            compute_metrics=not training,
            compute_batch_metrics=not training,
            candidate_sampling_probability=candidate_sampling_probability,
            # Item ids are only needed to remove accidental hits; not passed otherwise
            # to keep the metrics unchanged.
            candidate_ids=features["item_id"] if self._remove_accidental_hits else None,
            sample_weight=sample_weight,
        )
        self._user_to_item_tracker.update_state(user_to_item_loss)
        if not self._bidirectional_loss:
            self._loss_tracker.update_state(user_to_item_loss)
            return user_to_item_loss

        reverse_loss = item_to_user_loss(
            user_embeddings=user_embeddings,
            item_embeddings=item_embeddings,
            user_sampling_probability=features["user_sampling_probability"],
            user_ids=features["user_id"] if self._remove_accidental_hits else None,
            temperature=TEMPERATURE,
            user_logq_beta=self._user_logq_beta,
            loss=self.task._loss,
            sample_weight=sample_weight,
        )
        self._item_to_user_tracker.update_state(reverse_loss)
        total_loss = (
            self._loss_lambda * user_to_item_loss
            + (1.0 - self._loss_lambda) * reverse_loss
        )
        self._loss_tracker.update_state(total_loss)
        return total_loss

    @property
    def metrics(self):
        # Listed here so that Keras resets them at each epoch and logs them
        # (train and val_), next to the task's metrics.
        trackers = [self._loss_tracker, self._user_to_item_tracker]
        if self._bidirectional_loss:
            trackers.append(self._item_to_user_tracker)
        return super().metrics + trackers


class SingleTowerModel(tf.keras.models.Model):
    def __init__(
        self,
        data: pd.DataFrame,
        input_embedding_layers: dict,
        embedding_size: int,
        name: str = None,
        input_columns: dict = None,
        output_dense: tf.keras.layers.Dense = None,
    ):
        """input_columns: data column read by each block (default: its name).
        output_dense: last Dense layer, given when it is shared with the other tower
        (TwoTowersModel share_last_dense); default: the tower's own."""
        super().__init__(name=name)

        self.data = data
        self.input_embedding_layers = input_embedding_layers
        self._input_columns = dict(input_columns or {})

        def layer_name(suffix: str):
            # Explicit names make the exported weights readable (utils/export.py)
            return f"{name}_{suffix}" if name else None

        self._embedding_layers = {}
        for layer_name_, layer_class in self.input_embedding_layers.items():
            if isinstance(layer_class, NumericalFeatureProcessor):
                training_data = self.data[layer_name_]
            elif isinstance(layer_class, (VectorEmbeddingLayer, VectorLookupLayer)):
                training_data = None  # nothing to adapt (arrays, or a given table)
            else:
                training_data = self.data[layer_name_].unique()
            self._embedding_layers[layer_name_] = layer_class.build_sequential_layer(
                input_data=training_data, name=layer_name(layer_name_)
            )

        self._dense1 = tf.keras.layers.Dense(
            embedding_size * 2, activation="relu", name=layer_name("dense_1")
        )
        self._dense2 = output_dense or tf.keras.layers.Dense(
            embedding_size, name=layer_name("dense_2")
        )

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
