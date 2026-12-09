import json
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Optional

import numpy as np
import tensorflow as tf
from loguru import logger
from tensorflow.keras.layers import (
    Embedding,
    StringLookup,
    TextVectorization,
)


def _layer_name(name: Optional[str], suffix: str) -> Optional[str]:
    """Explicit Keras layer name `<name>_<suffix>`, or None (Keras auto-naming) when no
    name is given. Explicit names make the exported weights readable (see utils/export.py)."""
    return f"{name}_{suffix}" if name else None


class CustomInputLayer(ABC):
    @abstractmethod
    def build_sequential_layer(
        self, input_data: np.ndarray, name: Optional[str] = None
    ) -> tf.keras.Sequential:
        return NotImplementedError


class IdDropout(tf.keras.layers.Layer):
    """During training only, replaces each looked-up id by the unknown index (0) with
    probability `rate`, so the tower also learns to encode a row from its features alone
    and the unknown-id embedding row is trained (cold start). No weights; identity at
    inference."""

    def __init__(self, rate: float, oov_index: int = 0, **kwargs):
        kwargs["trainable"] = False
        super().__init__(**kwargs)
        if not 0.0 <= rate < 1.0:
            raise ValueError(f"IdDropout rate must be in [0, 1), got {rate}")
        self.rate = float(rate)
        self.oov_index = int(oov_index)

    def call(self, inputs, training=None):
        if not training or self.rate == 0.0:
            return inputs
        dropped = tf.random.uniform(tf.shape(inputs)) < self.rate
        return tf.where(
            dropped,
            tf.fill(tf.shape(inputs), tf.cast(self.oov_index, inputs.dtype)),
            inputs,
        )

    def get_config(self):
        config = super().get_config()
        config.update({"rate": self.rate, "oov_index": self.oov_index})
        return config


@dataclass
class StringEmbeddingLayer(CustomInputLayer):
    """StringEmbeddingLayer for creating string embedding layers.
    This layer converts string inputs to dense embeddings by first performing
    a vocabulary lookup and then mapping to a fixed-size embedding.
    Attributes:
        embedding_size: The dimensionality of the embedding output.
    Methods:
        build_sequential_layer: Builds a sequential model for string embedding.
            Args:
                input_data: A numpy array containing the vocabulary strings.
            Returns:
                A tf.keras.Sequential model that performs string lookup and embedding.
    """

    embedding_size: int
    id_dropout: float = 0.0

    def build_sequential_layer(
        self, input_data: np.ndarray, name: Optional[str] = None
    ) -> tf.keras.Sequential:
        """
        Creates a sequential layer with string lookup and embedding.
        With id_dropout > 0, an IdDropout layer between them sends a share of the ids
        to the unknown index during training.
        This method builds a sequential model that first converts string inputs to indices
        using a vocabulary derived from the input data, then maps those indices to
        dense embeddings of the specified size.
        Args:
            input_data (np.ndarray): An array containing the vocabulary strings to be used
                                     for the StringLookup layer.
            name (str, optional): Prefix of the layer names (e.g. `user_tower_user_id`).
        Returns:
            tf.keras.Sequential: A sequential model with StringLookup and Embedding layers.
        """

        id_dropout = (
            [IdDropout(self.id_dropout, name=_layer_name(name, "id_dropout"))]
            if self.id_dropout > 0
            else []
        )
        return tf.keras.Sequential(
            [
                StringLookup(vocabulary=input_data, name=_layer_name(name, "lookup")),
                *id_dropout,
                # We add an additional embedding to account for unknown tokens.
                Embedding(
                    input_dim=len(input_data) + 1,
                    output_dim=self.embedding_size,
                    name=_layer_name(name, "embedding"),
                ),
            ],
            name=name,
        )


NUMERIC_TRANSFORMS = (None, "log1p")


class ShiftedLog(tf.keras.layers.Layer):
    """y = ln((max(x, 0) + shift) / scale), with fixed shift > 0 and scale > 0 (no weights).

    shift = scale = 1 is log1p. The shift sets where the curve bends: nearly linear below it,
    logarithmic above. The scale only subtracts ln(scale), a constant that the following
    standardization removes. Nothing is learned: a learned shift or scale would move the input
    while its standardization statistics stay frozen.
    """

    def __init__(self, shift: float = 1.0, scale: float = 1.0, **kwargs):
        super().__init__(trainable=False, **kwargs)
        if shift <= 0 or scale <= 0:
            raise ValueError(
                "log1p_shift and log1p_scale must be > 0 (ln(0) for zero counts)"
            )
        self.shift = float(shift)
        self.scale = float(scale)

    def call(self, inputs):
        x = tf.maximum(tf.cast(inputs, self.compute_dtype), 0.0)
        return tf.math.log((x + self.shift) / self.scale)

    def get_config(self):
        config = super().get_config()
        config.pop("trainable", None)
        return {**config, "shift": self.shift, "scale": self.scale}


@dataclass
class NumericalFeatureProcessor(CustomInputLayer):
    """A custom layer for processing numerical features. This layer normalizes the input data
    and then applies a Dense layer with a specified number of units.
    Attributes:
        output_size (int): Number of units in the Dense layer.
    Methods:
        build_sequential_layer(input_data: np.ndarray) -> tf.keras.Sequential:
            Builds a sequential layer that normalizes the input data and applies a Dense layer.
        Args:
            input_data (np.ndarray): The input data to be processed.
        Returns:
            tf.keras.Sequential: A sequential model with normalization and Dense layers.
    """

    output_size: int  # Number of units in the Dense layer
    # None (raw value) or "log1p": t(x) = ln((max(x, 0) + log1p_shift) / log1p_scale), fixed,
    # then standardized on the transformed values. Defaults (1, 1) give log1p(x). Config:
    # {"type": "int", "embedding_size": 1, "transform": "log1p", "log1p_shift": 1, "log1p_scale": 1}
    transform: Optional[str] = None
    # Where the curve bends (> 0). 1 suits counters (on run 52603451 it bounds every counter to
    # |x̂| ≈ 4–5); a large value (≈ the median) suits a bounded value such as the credit.
    log1p_shift: float = 1.0
    # Divisor (> 0); only shifts t(x) by −ln(scale), which the standardization removes.
    log1p_scale: float = 1.0

    def build_sequential_layer(
        self, input_data: np.ndarray, name: Optional[str] = None
    ) -> tf.keras.Sequential:
        """
        Builds a sequential layer with normalization and dense layers.
        This method creates a sequential model that applies normalization using
        precomputed mean and variance from the input data, followed by a dense layer.
        Args:
            input_data: A numpy array containing the data to be used for computing
                normalization statistics.
        Returns:
            A tf.keras.Sequential model with a normalization layer and a dense layer.
        Note:
            The output size of the dense layer is determined by the class attribute
            `output_size`.
        """

        if self.transform not in NUMERIC_TRANSFORMS:
            raise ValueError(
                f"Unknown numeric transform {self.transform!r}: use one of {NUMERIC_TRANSFORMS}"
            )
        layers = []
        values = np.asarray(input_data, dtype="float64")
        if self.transform is not None:
            log = ShiftedLog(
                shift=self.log1p_shift,
                scale=self.log1p_scale,
                input_shape=(1,),
                name=_layer_name(name, "log1p"),
            )
            layers.append(log)
            values = np.log((np.clip(values, 0, None) + log.shift) / log.scale)

        # Precompute mean/variance offline (on the transformed values)
        mean = np.mean(values.astype("float32"))
        variance = np.var(values.astype("float32"))

        # Create and adapt the normalization layer to the data
        normalization = tf.keras.layers.Normalization(
            input_shape=(1,),
            mean=mean,
            variance=variance,
            name=_layer_name(name, "normalization"),
        )

        return tf.keras.Sequential(
            layers
            + [
                normalization,
                tf.keras.layers.Dense(
                    self.output_size, name=_layer_name(name, "dense")
                ),
            ],
            name=name,
        )


@dataclass
class TextEmbeddingLayer(CustomInputLayer):
    """TextEmbeddingLayer creates a text embedding sequential model.
    This layer converts text into fixed-length embeddings by first vectorizing the input text,
    then applying an embedding layer, and finally using global average pooling to create
    a fixed-size representation.
    Attributes:
        embedding_size: The dimension of the embedding vectors.
        max_tokens: The maximum number of tokens to keep in the vocabulary.
    Returns:
        A Sequential Keras model that converts text input to embeddings.
    """

    embedding_size: int
    max_tokens: int = 10000

    def build_sequential_layer(
        self, input_data: np.ndarray, name: Optional[str] = None
    ) -> tf.keras.Sequential:
        """
        Builds a sequential layer for text processing.
        This method creates a TensorFlow Sequential model that processes text data through
        vectorization, embedding, and pooling layers.
        Args:
            input_data (np.ndarray): The input text data to be processed and used for adapting
                                    the text vectorization layer.
        Returns:
            tf.keras.Sequential: A sequential model consisting of:
                - A TextVectorization layer with max_tokens set to self.max_tokens
                - An Embedding layer with output dimension of self.embedding_size
                - A GlobalAveragePooling1D layer
        """

        text_dataset = tf.data.Dataset.from_tensor_slices(input_data)
        text_vectorization_layer = TextVectorization(
            max_tokens=self.max_tokens,
            output_mode="int",
            name=_layer_name(name, "text_vectorization"),
        )
        text_vectorization_layer.adapt(text_dataset.batch(64))
        return tf.keras.Sequential(
            [
                text_vectorization_layer,
                Embedding(
                    input_dim=self.max_tokens,
                    output_dim=self.embedding_size,
                    name=_layer_name(name, "embedding"),
                ),
                tf.keras.layers.GlobalAveragePooling1D(
                    name=_layer_name(name, "pooling")
                ),
            ],
            name=name,
        )


VECTOR_OUTPUT_NORMS = ("layernorm", "l2", None)


class SliceFirst(tf.keras.layers.Layer):
    """Keeps the first `size` dimensions of a vector (Matryoshka truncation of a
    precomputed embedding). Fixed: no weights, never trained."""

    def __init__(self, size: int, **kwargs):
        kwargs["trainable"] = False
        super().__init__(**kwargs)
        if size <= 0:
            raise ValueError(f"SliceFirst size must be > 0, got {size}")
        self.size = int(size)

    def build(self, input_shape):
        last_dim = input_shape[-1]
        if last_dim is not None and last_dim < self.size:
            raise ValueError(
                f"{self.name}: input vectors have {last_dim} dimensions, "
                f"fewer than the {self.size} to keep"
            )
        super().build(input_shape)

    def call(self, inputs):
        sliced = inputs[..., : self.size]
        # Static width `size` even when the input width is unknown (exported tower
        # signature): the projection that follows needs it.
        sliced.set_shape(sliced.shape[:-1].concatenate([self.size]))
        return sliced

    def get_config(self):
        config = super().get_config()
        config.update({"size": self.size})
        return config


@dataclass
class VectorEmbeddingLayer(CustomInputLayer):
    """Encoder of a precomputed embedding (e.g. embedding-gemma item vectors).

    Keeps the first `input_dim` dimensions (Matryoshka truncation), L2-normalises
    them (their norm changes with the truncation), projects them with a linear Dense
    layer of `embedding_size` units, then normalises the result (`output_norm`):
    - "layernorm" (default): centres and scales each row to unit variance, with a
      learned gain and offset per coordinate; coordinates around 1 like the
      standardised numeric features, so the block learns at the same pace;
    - "l2": unit norm (coordinates around 1 / sqrt(embedding_size));
    - None: no normalisation (the projection is then linear, merged in effect with
      the tower's first Dense layer).
    The normalisation is the block's only nonlinearity; no activation, which would
    zero half of the coordinates before the tower's own ReLU.
    Attributes:
        embedding_size: Output dimension of the projection.
        input_dim: Number of leading dimensions kept from the input vector.
        output_norm: "layernorm", "l2" or None.
    """

    embedding_size: int
    input_dim: int = 128
    output_norm: Optional[str] = "layernorm"

    def build_sequential_layer(
        self, input_data: Optional[np.ndarray] = None, name: Optional[str] = None
    ) -> tf.keras.Sequential:
        if self.output_norm not in VECTOR_OUTPUT_NORMS:
            raise ValueError(
                f"output_norm must be one of {VECTOR_OUTPUT_NORMS}, got {self.output_norm!r}"
            )
        output_norm = {
            "layernorm": [
                # Small epsilon: the projection of a unit vector has a variance
                # around 1 / input_dim, which Keras' default 1e-3 would shrink.
                tf.keras.layers.LayerNormalization(
                    axis=-1, epsilon=1e-6, name=_layer_name(name, "output_layernorm")
                )
            ],
            "l2": [
                tf.keras.layers.UnitNormalization(
                    axis=-1, name=_layer_name(name, "output_l2")
                )
            ],
            None: [],
        }[self.output_norm]
        return tf.keras.Sequential(
            [
                SliceFirst(self.input_dim, name=_layer_name(name, "slice")),
                tf.keras.layers.UnitNormalization(
                    axis=-1, name=_layer_name(name, "input_l2")
                ),
                tf.keras.layers.Dense(
                    self.embedding_size, name=_layer_name(name, "projection")
                ),
                *output_norm,
            ],
            name=name,
        )


@dataclass
class VectorLookupLayer(CustomInputLayer):
    """Encoder of a precomputed embedding stored once per id (e.g. the item metadata
    embedding-gemma vector), looked up by the block's input column (e.g. item_id).

    StringLookup on the ids -> frozen Embedding holding the vectors (cut to
    `input_dim`; row 0, unknown ids, is zeros) -> the same layers as
    VectorEmbeddingLayer: L2 normalisation, linear Dense of `embedding_size` units,
    `output_norm` ("layernorm" default, "l2" or None). The vectors are not trained
    and not repeated on every training row.
    Attributes:
        embedding_size: Output dimension of the projection.
        ids: (N,) ids of the table (strings).
        vectors: (N, >= input_dim) vectors, row i for ids[i].
        input_dim: Number of leading dimensions kept from each vector.
        output_norm: "layernorm", "l2" or None.
    """

    embedding_size: int
    ids: np.ndarray
    vectors: np.ndarray
    input_dim: int = 128
    output_norm: Optional[str] = "layernorm"

    def build_sequential_layer(
        self, input_data: Optional[np.ndarray] = None, name: Optional[str] = None
    ) -> tf.keras.Sequential:
        if self.output_norm not in VECTOR_OUTPUT_NORMS:
            raise ValueError(
                f"output_norm must be one of {VECTOR_OUTPUT_NORMS}, got {self.output_norm!r}"
            )
        ids = np.asarray(self.ids).astype(str)
        if len(np.unique(ids)) != len(ids):
            raise ValueError("VectorLookupLayer ids must be unique")
        vectors = np.asarray(self.vectors, dtype=np.float32)
        if vectors.ndim != 2 or vectors.shape[1] < self.input_dim:
            raise ValueError(
                f"vectors must be (N, >= {self.input_dim}), got {vectors.shape}"
            )
        table = np.vstack(
            [np.zeros((1, self.input_dim), np.float32), vectors[:, : self.input_dim]]
        )
        # Built and filled here (not with a Constant initializer, which would copy the
        # whole table into the saved model's config).
        embedding = Embedding(
            input_dim=len(table),
            output_dim=self.input_dim,
            trainable=False,
            name=_layer_name(name, "vectors"),
        )
        # under the layer's name scope, as Keras does on first call, so that the
        # variable is "<name>_vectors/embeddings" (export: weights.npz, manifest)
        with tf.name_scope(embedding.name):
            embedding.build((None,))
        embedding.set_weights([table])
        projection = VectorEmbeddingLayer(
            embedding_size=self.embedding_size,
            input_dim=self.input_dim,
            output_norm=self.output_norm,
        ).build_sequential_layer(name=name)
        return tf.keras.Sequential(
            [
                StringLookup(vocabulary=ids, name=_layer_name(name, "lookup")),
                embedding,
                # input L2, projection, output norm (no slice: the table is at input_dim)
                *projection.layers[1:],
            ],
            name=name,
        )


@dataclass
class PretainedEmbeddingLayer(CustomInputLayer):
    """PretainedEmbeddingLayer creates a non-trainable embedding layer initialized with pre-trained weights.
    This class inherits from CustomInputLayer and builds a sequential layer that consists of a StringLookup
    followed by an Embedding layer initialized with pre-trained weights.
    Attributes:
        embedding_size (int): The dimensionality of the embedding vectors.
        embedding_initialisation_weights (list): A list of string representations of embedding vectors to
            initialize the embedding matrix.
    Methods:
        convert_str_emb_to_matrix(emb_list, emb_size): Converts a list of string embeddings to a numeric matrix.
        build_sequential_layer(vocabulary): Builds and returns a sequential layer with StringLookup and Embedding.
    """

    embedding_size: int
    embedding_initialisation_weights: list

    def convert_str_emb_to_matrix(self, emb_list, emb_size):
        """
        Convert a list of string embeddings to a matrix.
        This function takes a list of string embeddings, where each string is expected
        to be a JSON representation of a list of floats. It then converts each string
        into an array and stacks them to form a matrix. The first row of the matrix
        is reserved for an unknown token, represented as a zero vector.
        Args:
            emb_list (list): List of string embeddings, each is a JSON string representing a list of floats.
            emb_size (int): Size of each embedding vector.
        Returns:
            numpy.matrix: A matrix containing the embeddings, with the first row
                being a zero vector for the unknown token.
        Note:
            If parsing a string embedding fails, it will be replaced with a zero vector.
        """

        # here we account for UNK token
        float_emb = [np.array([0] * emb_size)]
        for str_emb in emb_list:
            try:
                emb = json.loads(str_emb)
            except Exception:
                emb = [0] * emb_size
            float_emb.append(np.array(emb))
        emb_matrix = np.matrix(float_emb)
        return emb_matrix

    def build_sequential_layer(
        self, input_data: np.ndarray, name: Optional[str] = None
    ):
        """
        Builds a sequential layer with pretrained embeddings for text processing.
        This method creates a sequential layer that first performs string lookup using the provided vocabulary
        and then applies pretrained embeddings. The embedding weights are initialized from the class's
        embedding_initialisation_weights attribute and are set to be non-trainable.
        Args:
            input_data (np.ndarray): Array of vocabulary terms for the StringLookup layer.
        Returns:
            tf.keras.Sequential: A sequential model with StringLookup and Embedding layers.
        Note:
            The embedding size is determined by the self.embedding_size attribute.
            The embedding weights are loaded from self.embedding_initialisation_weights.
        """

        logger.info("Pretained layer...")
        logger.info("Init emb...")
        pretrained_emb = self.convert_str_emb_to_matrix(
            self.embedding_initialisation_weights, self.embedding_size
        )
        embedding = Embedding(
            input_dim=len(pretrained_emb),
            output_dim=self.embedding_size,
            weights=[pretrained_emb],
            trainable=False,
            name=_layer_name(name, "embedding") or "embedding",
        )
        logger.info("Building sequential...")
        pretained_layer = tf.keras.Sequential(
            [
                StringLookup(vocabulary=input_data, name=_layer_name(name, "lookup")),
                embedding,
            ],
            name=name,
        )
        logger.info("Return pretrained_layer")
        return pretained_layer
