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
        mlflow.log_metrics(
            dict(
                {
                    # last batch of the epoch only (TFRS returns the batch loss)
                    "loss": logs.get("loss", 0),
                    "val_loss": logs.get("val_loss", 0),
                    # means over all the epoch's batches / the whole validation set
                    "epoch_loss": logs.get("epoch_loss", 0),
                    "val_epoch_loss": logs.get("val_epoch_loss", 0),
                    # epoch mean of a learnable temperature (absent otherwise)
                    **{
                        name: logs[name]
                        for name in ("epoch_temperature",)
                        if name in logs
                    },
                }
            ),
            step=self.total_epoch,
        )


class LinearWarmup(tf.keras.callbacks.Callback):
    """Raises the learning rate linearly from target / steps to `target` over the
    first `steps` training steps, then leaves it alone (ReduceLROnPlateau can lower
    it afterwards). Keeps Adam's first updates small while its per-parameter
    statistics are estimated from few gradients."""

    def __init__(self, target: float, steps: int):
        super().__init__()
        if steps <= 0:
            raise ValueError(f"LinearWarmup steps must be > 0, got {steps}")
        self.target = float(target)
        self.steps = int(steps)
        self.step = 0

    def on_train_batch_begin(self, batch, logs=None):
        if self.step < self.steps:
            tf.keras.backend.set_value(
                self.model.optimizer.learning_rate,
                self.target * (self.step + 1) / self.steps,
            )
        self.step += 1
