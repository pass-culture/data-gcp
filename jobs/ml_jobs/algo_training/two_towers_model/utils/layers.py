import json
from abc import ABC, abstractmethod
from dataclasses import dataclass

import numpy as np
import tensorflow as tf
from loguru import logger
from tensorflow.keras.layers import (
    Embedding,
    StringLookup,
    TextVectorization,
)


class CustomInputLayer(ABC):
    @abstractmethod
    def build_sequential_layer(self, input_data: np.ndarray) -> tf.keras.Sequential:
        return NotImplementedError


class IdDropout(tf.keras.layers.Layer):
    """During training only, replaces each looked-up id by the unknown index (0) with
    probability `rate`, so the tower also learns to encode a row from its features alone
    and the unknown-id embedding row is trained (cold start). No weights; identity at
    inference. Ids already unknown (e.g. outside the k-core vocabulary) stay at 0."""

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
        config.pop("trainable", None)
        return {**config, "rate": self.rate, "oov_index": self.oov_index}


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

    def build_sequential_layer(self, input_data: np.ndarray) -> tf.keras.Sequential:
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
        Returns:
            tf.keras.Sequential: A sequential model with StringLookup and Embedding layers.
        """

        id_dropout = [IdDropout(self.id_dropout)] if self.id_dropout > 0 else []
        return tf.keras.Sequential(
            [
                StringLookup(vocabulary=input_data),
                *id_dropout,
                # We add an additional embedding to account for unknown tokens.
                Embedding(
                    input_dim=len(input_data) + 1,
                    output_dim=self.embedding_size,
                ),
            ]
        )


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

    def build_sequential_layer(self, input_data: np.ndarray) -> tf.keras.Sequential:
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

        # Precompute mean/variance offline
        mean = np.mean(input_data.astype("float32"))
        variance = np.var(input_data.astype("float32"))

        # Create and adapt the normalization layer to the data
        normalization = tf.keras.layers.Normalization(
            input_shape=(1,), mean=mean, variance=variance
        )

        return tf.keras.Sequential(
            [normalization, tf.keras.layers.Dense(self.output_size)]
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

    def build_sequential_layer(self, input_data: np.ndarray) -> tf.keras.Sequential:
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
        )
        text_vectorization_layer.adapt(text_dataset.batch(64))
        return tf.keras.Sequential(
            [
                text_vectorization_layer,
                Embedding(
                    input_dim=self.max_tokens,
                    output_dim=self.embedding_size,
                ),
                tf.keras.layers.GlobalAveragePooling1D(),
            ]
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

    def build_sequential_layer(self, input_data: np.ndarray):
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
            name="embedding",
        )
        logger.info("Building sequential...")
        pretained_layer = tf.keras.Sequential(
            [
                StringLookup(vocabulary=input_data),
                embedding,
            ]
        )
        logger.info("Return pretrained_layer")
        return pretained_layer


class MaskedVectorProjection(tf.keras.layers.Layer):
    """L2 normalisation -> linear Dense(units) -> LayerNormalization, then zeroed for
    the rows whose input vector is all zeros (item without a vector, or unknown id).

    Without the mask, a zero vector gives the Dense bias alone, a nearly constant row
    that the LayerNorm divides by sqrt(var + epsilon), var close to 0: up to x1000,
    i.e. extreme embeddings and loss spikes. Zero output = no semantic signal: the
    tower relies on the other features for those rows."""

    def __init__(self, units: int, **kwargs):
        super().__init__(**kwargs)
        self.units = int(units)
        self.l2 = tf.keras.layers.UnitNormalization(axis=-1)
        self.projection = tf.keras.layers.Dense(self.units)
        # Small epsilon: the projection of a unit vector has a variance around
        # 1 / input_dim, which Keras' default 1e-3 would shrink.
        self.norm = tf.keras.layers.LayerNormalization(axis=-1, epsilon=1e-6)

    def call(self, inputs):
        has_vector = tf.cast(
            tf.reduce_any(tf.not_equal(inputs, 0.0), axis=-1, keepdims=True),
            inputs.dtype,
        )
        return self.norm(self.projection(self.l2(inputs))) * has_vector

    def get_config(self):
        return {**super().get_config(), "units": self.units}


@dataclass
class VectorLookupLayer(CustomInputLayer):
    """Encoder of a precomputed embedding stored once per id (e.g. the item metadata
    embedding-gemma vector), looked up by the block's input column (e.g. item_id).

    StringLookup on the ids -> frozen Embedding holding the vectors (cut to `input_dim`;
    row 0, unknown ids, is zeros) -> L2 normalisation -> linear Dense of
    `embedding_size` units -> LayerNormalization, zeroed for items without a vector
    (MaskedVectorProjection). The LayerNorm is the block's only
    nonlinearity: it brings the coordinates around 1, like the standardised numeric
    features. The vectors are not trained and not repeated on every training row.

    Attributes:
        embedding_size: Output dimension of the projection.
        ids: (N,) ids of the table (strings).
        vectors: (N, >= input_dim) vectors, row i for ids[i].
        input_dim: Number of leading dimensions kept from each vector.
    """

    embedding_size: int
    ids: np.ndarray
    vectors: np.ndarray
    input_dim: int = 128

    def build_sequential_layer(
        self, input_data: np.ndarray = None
    ) -> tf.keras.Sequential:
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
        # Filled with set_weights, not a Constant initializer, which would copy the
        # whole table into the saved model's config.
        embedding = Embedding(
            input_dim=len(table), output_dim=self.input_dim, trainable=False
        )
        embedding.build((None,))
        embedding.set_weights([table])
        return tf.keras.Sequential(
            [
                StringLookup(vocabulary=ids),
                embedding,
                MaskedVectorProjection(self.embedding_size),
            ]
        )
