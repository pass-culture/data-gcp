import mlflow
import tensorflow as tf

from commons.mlflow_tools import connect_remote_mlflow


class MLFlowLogging(tf.keras.callbacks.Callback):
    def __init__(self, export_path: str):
        super(MLFlowLogging, self).__init__()
        self.export_path = export_path
        self.total_epoch = 0
        self.total_batch = 0

    def on_batch_end(self, batch, logs=None):
        self.total_batch += 1
        mlflow.log_metrics(
            dict(
                {
                    "batch_loss": logs.get("loss", 0),
                }
            ),
            step=self.total_batch,
        )

    def on_epoch_end(self, epoch, logs=None):
        # renew http token in case train is long
        connect_remote_mlflow()
        self.total_epoch += 1
        mlflow.log_metrics(epoch_metrics(logs, self.model), step=self.total_epoch)


def epoch_metrics(logs, model) -> dict:
    """Metrics logged at the end of an epoch: every numeric value of the Keras logs
    (loss, val_loss, the loss of each direction, train and val_) and the learning rate
    used during the epoch (before a possible ReduceLROnPlateau halving)."""
    metrics = {
        name: float(value)
        for name, value in (logs or {}).items()
        if isinstance(value, (int, float)) or hasattr(value, "__float__")
    }
    metrics.setdefault("loss", 0.0)
    metrics.setdefault("val_loss", 0.0)
    optimizer = getattr(model, "optimizer", None)
    if optimizer is not None:
        metrics["learning_rate"] = float(
            tf.keras.backend.get_value(optimizer.learning_rate)
        )
    return metrics
