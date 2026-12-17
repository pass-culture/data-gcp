import mlflow
import numpy as np
import pandas as pd
import tensorflow as tf
from recommenders.evaluation.python_evaluation import recall_at_k

from commons.mlflow_tools import connect_remote_mlflow
from two_towers_model.utils.baseline_prediction import (
    SEEN_ITEMS_MARGIN,
    filter_predictions,
)

BATCH_LOSS_LOG_FREQUENCY = 50
EMBEDDING_BATCH_SIZE = 4096
QUERY_BATCH_SIZE = 512


class MLFlowLogging(tf.keras.callbacks.Callback):
    def __init__(self, export_path: str):
        super(MLFlowLogging, self).__init__()
        self.export_path = export_path
        self.total_epoch = 0
        self.total_batch = 0

    def on_batch_end(self, batch, logs=None):
        self.total_batch += 1
        if self.total_batch % BATCH_LOSS_LOG_FREQUENCY == 0:
            mlflow.log_metrics(
                {"batch_loss": logs.get("loss", 0)}, step=self.total_batch
            )

    def on_epoch_end(self, epoch, logs=None):
        # renew http token in case train is long
        connect_remote_mlflow()
        self.total_epoch += 1
        mlflow.log_metrics(
            epoch_metrics(logs, self.model.optimizer), step=self.total_epoch
        )


def epoch_metrics(logs: dict | None, optimizer) -> dict[str, float]:
    """Every numeric value of the epoch logs (loss, epoch_loss, val_epoch_loss,
    val_recall_at_k...), the learning rate used at the end of the epoch, before a
    possible ReduceLROnPlateau halving when this callback runs before it, and
    epoch_loss_gap = val_epoch_loss - epoch_loss, the generalization gap."""
    metrics = {
        name: float(value)
        for name, value in (logs or {}).items()
        if isinstance(value, (int, float, np.number))
    }
    if {"epoch_loss", "val_epoch_loss"} <= metrics.keys():
        metrics["epoch_loss_gap"] = metrics["val_epoch_loss"] - metrics["epoch_loss"]
    metrics["learning_rate"] = float(
        tf.keras.backend.get_value(optimizer.learning_rate)
    )
    return metrics


class ValidationRecall(tf.keras.callbacks.Callback):
    """Recall@k of a fixed sample of validation users at the end of each epoch, written
    to the logs as val_recall_at_{k}: the protocol of the final evaluation, with the
    validation items as candidates and the items seen in training removed.

    Must come before the callbacks that read the value (ReduceLROnPlateau,
    EarlyStopping, MLFlowLogging): Keras passes them the same logs, in list order."""

    def __init__(
        self,
        user_inputs: dict[str, np.ndarray],
        user_ids: np.ndarray,
        item_inputs: dict[str, np.ndarray],
        item_ids: np.ndarray,
        validation_pairs: pd.DataFrame,
        train_pairs: pd.DataFrame,
        k: int = 100,
    ):
        super().__init__()
        self.user_inputs = user_inputs
        self.user_ids = user_ids
        self.item_inputs = item_inputs
        self.item_ids = item_ids
        self.validation_pairs = validation_pairs
        self.train_pairs = train_pairs
        self.k = k

    def on_epoch_end(self, epoch, logs=None):
        if logs is None:
            return
        logs[f"val_recall_at_{self.k}"] = recall_from_embeddings(
            user_embeddings=embed(self.model.user_model, self.user_inputs),
            user_ids=self.user_ids,
            item_embeddings=embed(self.model.item_model, self.item_inputs),
            item_ids=self.item_ids,
            validation_pairs=self.validation_pairs,
            train_pairs=self.train_pairs,
            k=self.k,
        )


def embed(tower: tf.keras.Model, inputs: dict[str, np.ndarray]) -> np.ndarray:
    """Embeddings of the rows of inputs, computed by chunks."""
    row_count = len(next(iter(inputs.values())))
    return np.concatenate(
        [
            tower(
                {
                    name: values[start : start + EMBEDDING_BATCH_SIZE]
                    for name, values in inputs.items()
                },
                training=False,
            ).numpy()
            for start in range(0, row_count, EMBEDDING_BATCH_SIZE)
        ]
    )


def recall_from_embeddings(
    user_embeddings: np.ndarray,
    user_ids: np.ndarray,
    item_embeddings: np.ndarray,
    item_ids: np.ndarray,
    validation_pairs: pd.DataFrame,
    train_pairs: pd.DataFrame,
    k: int,
) -> float:
    """Recall@k of each user's top items by dot product, once the items the user saw
    in training are removed. validation_pairs and train_pairs: user_id, item_id."""
    retrieved = min(k + SEEN_ITEMS_MARGIN, len(item_ids))
    top_scores, top_indices = [], []
    for start in range(0, len(user_ids), QUERY_BATCH_SIZE):
        top = tf.math.top_k(
            tf.matmul(
                user_embeddings[start : start + QUERY_BATCH_SIZE],
                item_embeddings,
                transpose_b=True,
            ),
            k=retrieved,
        )
        top_scores.append(top.values.numpy())
        top_indices.append(top.indices.numpy())
    predictions = pd.DataFrame(
        {
            "user_id": np.repeat(user_ids, retrieved),
            "item_id": np.asarray(item_ids)[np.concatenate(top_indices).ravel()],
            "score": np.concatenate(top_scores).ravel(),
        }
    )
    return recall_at_k(
        validation_pairs,
        filter_predictions(predictions, train_pairs),
        col_user="user_id",
        col_item="item_id",
        col_prediction="score",
        relevancy_method="top_k",
        k=k,
    )
