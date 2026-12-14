import os

################################  To use Keras 2 instead of 3  ################################
# See [TensorFlow + Keras 2 backwards compatibility section](https://keras.io/getting_started/)
os.environ["TF_USE_LEGACY_KERAS"] = "1"
###############################################################################################

import json
from collections import OrderedDict

import mlflow
import numpy as np
import pandas as pd
import tensorflow as tf
import typer
from loguru import logger

from commons.constants import (
    CONFIGS_PATH,
    ENV_SHORT_NAME,
    MLFLOW_RUN_ID_FILENAME,
    MODEL_DIR,
    STORAGE_PATH,
    TRAIN_DIR,
)
from commons.data_collect_queries import read_from_gcs
from commons.mlflow_tools import connect_remote_mlflow, get_mlflow_experiment
from two_towers_model.models.match_model import MatchModel
from two_towers_model.models.two_towers_model import (
    TwoTowersModel,
    get_input_columns,
)
from two_towers_model.utils.callbacks import MLFlowLogging, ValidationRecall
from two_towers_model.utils.logging import get_git_current_branch

VERBOSE = 2
RECALL_K = 50
LR_SCHEDULES = ("plateau", "cosine", "step")
VALIDATION_SEED = 0
# Defaults of the optional "training" block of a features config (see
# get_training_options)
DEFAULT_TRAINING_OPTIONS = {
    "learning_rate": 0.1,
    "epochs": 100,
    "epoch_count_per_shuffle": 5,
    "lr_schedule": "plateau",
    "warmup_ratio": 0.0,
    "lr_decay_per_pass": 0.1,
    "lr_patience": 2,
    "early_stopping_patience": 10,
    "min_delta": 0.001,
    "monitor": "val_recall_at_50",
    "temperature": 0.05,
    "remove_accidental_hits": False,
    "recall_user_count": 5000,
}


def setup_gpu_environment():
    """Sets up the GPU environment."""
    if not tf.config.list_physical_devices("GPU"):
        raise Exception("No Cuda device found")

    physical_devices = tf.config.list_physical_devices("GPU")
    for gpu in physical_devices:
        tf.config.experimental.set_memory_growth(gpu, True)
    tf.config.experimental.enable_tensor_float_32_execution(False)


def load_features(config_file_name: str):
    """Loads feature configurations and training options from the specified JSON file."""
    with open(
        f"{MODEL_DIR}/{CONFIGS_PATH}/{config_file_name}.json",
        mode="r",
        encoding="utf-8",
    ) as config_file:
        features = json.load(config_file, object_pairs_hook=OrderedDict)
    return (
        features["user_embedding_layers"],
        features["item_embedding_layers"],
        features.get("input_prediction_feature", "user_id"),
        get_training_options(features.get("training", {})),
    )


def get_training_options(options: dict) -> dict:
    """The training hyperparameters: the optional "training" block of a config, with
    DEFAULT_TRAINING_OPTIONS for the absent keys.

    An epoch is 1 / epoch_count_per_shuffle of the training data. lr_schedule
    "plateau" halves the learning rate when `monitor` has not improved for lr_patience
    epochs; "cosine" decays it to 0 over all the epochs, after a linear warmup over
    warmup_ratio of the steps; "step" multiplies it by lr_decay_per_pass at the start
    of each new pass on the data, every epoch_count_per_shuffle epochs. monitor: val_recall_at_50 (computed on
    recall_user_count validation users), or val_epoch_loss. The validation loss keeps
    rising after the first pass on the data while the recall still improves: it
    measures the confidence of the model on new pairs more than their ranking."""
    unknown_options = set(options) - set(DEFAULT_TRAINING_OPTIONS)
    if unknown_options:
        raise ValueError(f"Unknown training options: {sorted(unknown_options)}")
    training_options = {**DEFAULT_TRAINING_OPTIONS, **options}
    if training_options["lr_schedule"] not in LR_SCHEDULES:
        raise ValueError(
            f"lr_schedule must be one of {LR_SCHEDULES}, "
            f"not {training_options['lr_schedule']}"
        )
    return training_options


def with_id_column(columns: list[str], id_column: str) -> list[str]:
    """The id column first, then the others: the final embeddings (MatchModel) take
    the first user column as the user id, also when the id is not a feature."""
    return [id_column] + [column for column in columns if column != id_column]


def convert_df_to_tensor_dict(df: pd.DataFrame) -> dict[str, tf.Tensor]:
    features_dict = {}

    for column in df.columns:
        if df[column].dtype == "object":
            features_dict[column] = df[column].astype(str).values
        else:
            features_dict[column] = df[column].values
    return features_dict


def load_datasets(
    training_table_name: str,
    validation_table_name: str,
    user_columns: list[str],
    item_columns: list[str],
    input_prediction_feature: str,
):
    """Loads and prepares training and validation datasets."""
    logger.info("Loading & processing datasets")

    train_data = read_from_gcs(
        storage_path=STORAGE_PATH, table_name=training_table_name
    )[user_columns + item_columns].pipe(compute_candidate_sampling_probabilities)

    # Shuffled once: the batches of the validation loss mix users and dates
    validation_data = (
        read_from_gcs(storage_path=STORAGE_PATH, table_name=validation_table_name)[
            user_columns + item_columns
        ]
        .pipe(compute_candidate_sampling_probabilities)
        .sample(frac=1, random_state=VALIDATION_SEED)
        .reset_index(drop=True)
    )

    train_user_data = (
        train_data[user_columns]
        .drop_duplicates(subset=[input_prediction_feature])
        .reset_index(drop=True)
    )
    train_item_data = (
        train_data[item_columns]
        .drop_duplicates(subset=["item_id"])
        .reset_index(drop=True)
    )

    return train_data, validation_data, train_user_data, train_item_data


def compute_candidate_sampling_probabilities(data: pd.DataFrame):
    dict = data["item_id"].value_counts(normalize=True).to_dict()
    return data.assign(
        **{
            "candidate_sampling_probability": data["item_id"]
            .map(dict)
            .astype("float32")
        }
    )


def load_pretrained_vectors(
    layers_config: dict, data: pd.DataFrame
) -> dict[str, dict[str, np.ndarray]]:
    """Loads the vectors of each `pretrained_lookup` feature, keyed by the id in its
    `input_feature` column, for the ids present in data."""
    pretrained_vectors = {}
    for name, layer in layers_config.items():
        if layer["type"] != "pretrained_lookup":
            continue
        id_column = layer["input_feature"]
        ids = data[id_column]
        vectors_df = read_from_gcs(
            storage_path=STORAGE_PATH, table_name=layer["source_table"]
        )
        vectors_df = vectors_df[vectors_df[id_column].isin(ids)]
        pretrained_vectors[name] = {
            id_: np.asarray(vector, dtype="float32")
            for id_, vector in zip(
                vectors_df[id_column], vectors_df[layer["vector_column"]]
            )
        }
        coverage = len(pretrained_vectors[name]) / ids.nunique()
        logger.info(f"{name}: {coverage:.1%} of training {id_column}s have a vector")
        mlflow.log_metric(f"{name}_coverage", coverage)
    return pretrained_vectors


def build_tf_datasets(
    train_data, validation_data, train_user_data, train_item_data, batch_size
):
    """Builds TensorFlow datasets for training and evaluation."""
    logger.info("Building tf datasets")

    train_dataset = (
        tf.data.Dataset.from_tensor_slices(train_data.pipe(convert_df_to_tensor_dict))
        .cache()
        .shuffle(buffer_size=len(train_data), reshuffle_each_iteration=True)
        .batch(batch_size=batch_size)
        .prefetch(tf.data.AUTOTUNE)
    )

    validation_dataset = (
        tf.data.Dataset.from_tensor_slices(
            validation_data.pipe(convert_df_to_tensor_dict)
        )
        .batch(batch_size=batch_size)
        .cache()
        .prefetch(tf.data.AUTOTUNE)
    )

    user_dataset = (
        tf.data.Dataset.from_tensor_slices(
            train_user_data.pipe(convert_df_to_tensor_dict)
        )
        .batch(batch_size, drop_remainder=False)
        .cache()
        .prefetch(tf.data.AUTOTUNE)
    )

    item_dataset = (
        tf.data.Dataset.from_tensor_slices(
            train_item_data.pipe(convert_df_to_tensor_dict)
        )
        .batch(batch_size, drop_remainder=False)
        .cache()
        .prefetch(tf.data.AUTOTUNE)
    )

    return (
        train_dataset,
        validation_dataset,
        user_dataset,
        item_dataset,
    )


def initialize_mlflow(experiment_name: str, run_name: str):
    """Initializes MLFlow and starts a new run."""
    connect_remote_mlflow()
    experiment = get_mlflow_experiment(experiment_name)
    mlflow.start_run(experiment_id=experiment.experiment_id, run_name=run_name)
    logger.info("Connected to MLFlow")
    run_id = mlflow.active_run().info.run_id
    with open(f"{MODEL_DIR}/{MLFLOW_RUN_ID_FILENAME}.txt", mode="w") as file:
        file.write(run_id)
    return run_id


def log_mlflow_params(
    config_file_name: str,
    training_options: dict,
    extra_params: dict,
) -> None:
    """Logs parameters and additional information to MLFlow."""
    mlflow.log_params(
        {
            "environment": ENV_SHORT_NAME,
            "git_branch": get_git_current_branch(),
            **training_options,
            **extra_params,
        }
    )
    mlflow.log_artifact(
        f"{MODEL_DIR}/{CONFIGS_PATH}/{config_file_name}.json", artifact_path="configs"
    )


def build_validation_recall(
    train_data: pd.DataFrame,
    validation_data: pd.DataFrame,
    train_user_data: pd.DataFrame,
    train_item_data: pd.DataFrame,
    user_id_column: str,
    user_count: int,
) -> ValidationRecall:
    """ValidationRecall of a fixed sample of user_count validation users, on their
    distinct validation (user, item) pairs, against all the validation items. Their
    features come from the training data, which holds every validation user and item."""
    validation_users = pd.Series(validation_data[user_id_column].unique())
    users = validation_users.sample(
        n=min(user_count, len(validation_users)), random_state=VALIDATION_SEED
    )
    user_rows = train_user_data[train_user_data[user_id_column].isin(users)]
    item_rows = train_item_data[
        train_item_data["item_id"].isin(validation_data["item_id"].unique())
    ]

    def user_pairs(data: pd.DataFrame) -> pd.DataFrame:
        return (
            data.loc[data[user_id_column].isin(users), [user_id_column, "item_id"]]
            .drop_duplicates()
            .rename(columns={user_id_column: "user_id"})
        )

    logger.info(
        f"Validation recall on {len(user_rows)} users and {len(item_rows)} items"
    )
    return ValidationRecall(
        user_inputs=convert_df_to_tensor_dict(user_rows),
        user_ids=user_rows[user_id_column].to_numpy(),
        item_inputs=convert_df_to_tensor_dict(item_rows),
        item_ids=item_rows["item_id"].to_numpy(),
        validation_pairs=user_pairs(validation_data),
        train_pairs=user_pairs(train_data),
        k=RECALL_K,
    )


def get_learning_rate(training_options: dict, steps_per_epoch: int):
    """The initial Adam learning rate with the plateau schedule, a constant rate per
    pass on the data with the step schedule, else a cosine decay to 0 over all the
    steps, after a linear warmup from 0."""
    learning_rate = training_options["learning_rate"]
    if training_options["lr_schedule"] == "plateau":
        return learning_rate
    if training_options["lr_schedule"] == "step":
        return tf.keras.optimizers.schedules.ExponentialDecay(
            initial_learning_rate=learning_rate,
            decay_steps=training_options["epoch_count_per_shuffle"] * steps_per_epoch,
            decay_rate=training_options["lr_decay_per_pass"],
            staircase=True,
        )
    total_steps = training_options["epochs"] * steps_per_epoch
    warmup_steps = int(training_options["warmup_ratio"] * total_steps)
    if warmup_steps == 0:
        return tf.keras.optimizers.schedules.CosineDecay(
            initial_learning_rate=learning_rate, decay_steps=total_steps
        )
    return tf.keras.optimizers.schedules.CosineDecay(
        initial_learning_rate=0.0,
        decay_steps=max(total_steps - warmup_steps, 1),
        warmup_target=learning_rate,
        warmup_steps=warmup_steps,
    )


def train_two_tower_model(
    train_dataset: tf.data.Dataset,
    validation_dataset: tf.data.Dataset,
    two_tower_model: TwoTowersModel,
    training_steps: int,
    validation_steps: int,
    run_id: int,
    training_options: dict,
    validation_recall: ValidationRecall,
):
    """
    Trains a two-tower model with early stopping and, with the plateau schedule,
    learning rate reduction.

    Args:
        train_dataset (tf.data.Dataset): TensorFlow dataset for training.
        validation_dataset (tf.data.Dataset): TensorFlow dataset for validation.
        two_tower_model (TwoTowersModel): The initialized two-tower model to be trained.
        training_steps (int): Number of steps per epoch during training.
        validation_steps (int): Number of steps for validation.
        run_id (str): Unique identifier for the training run, used for logging.
        training_options (dict): See get_training_options.
        validation_recall (ValidationRecall): Callback adding val_recall_at_k to the
            logs, first so that the other callbacks can monitor it.

    Returns:
        tf.keras.callbacks.History: The logs of each epoch. The model is trained
            in-place, with the weights of its best epoch.

    Note:
        An epoch is 1 / epoch_count_per_shuffle of the training data, so that the
        callbacks act several times per pass on the data.
    """

    # No validation on metrics during training
    two_tower_model.set_task(item_dataset=None)
    two_tower_model.compile(
        optimizer=tf.keras.optimizers.Adam(
            learning_rate=get_learning_rate(training_options, training_steps)
        )
    )

    monitor = training_options["monitor"]
    mode = "max" if "recall" in monitor else "min"
    callbacks = [
        validation_recall,
        MLFlowLogging(export_path=f"{TRAIN_DIR}/{ENV_SHORT_NAME}/{run_id}/"),
    ]
    if training_options["lr_schedule"] == "plateau":
        callbacks.append(
            tf.keras.callbacks.ReduceLROnPlateau(
                monitor=monitor,
                mode=mode,
                factor=0.5,
                patience=training_options["lr_patience"],
                min_delta=training_options["min_delta"],
                verbose=1,
            )
        )
    callbacks.append(
        tf.keras.callbacks.EarlyStopping(
            monitor=monitor,
            mode=mode,
            patience=training_options["early_stopping_patience"],
            min_delta=training_options["min_delta"],
            restore_best_weights=True,
            verbose=1,
        )
    )

    repeated_train_dataset = train_dataset.repeat()
    return two_tower_model.fit(
        repeated_train_dataset,
        epochs=training_options["epochs"],
        steps_per_epoch=training_steps,
        validation_data=validation_dataset,
        validation_steps=validation_steps,
        callbacks=callbacks,
        verbose=VERBOSE,
    )


def save_model_and_embeddings(
    user_dataset,
    item_dataset,
    two_tower_model,
    train_user_data,
    train_item_data,
    embedding_size,
    run_id,
):
    """Saves the trained model and embeddings."""
    logger.info("Predicting final user embeddings")
    user_embeddings = two_tower_model.user_model.predict(user_dataset, verbose=VERBOSE)
    logger.info("Predicting final item embeddings")
    item_embeddings = two_tower_model.item_model.predict(item_dataset, verbose=VERBOSE)

    logger.info("Building and saving the MatchModel")
    match_model = MatchModel(
        user_input=train_user_data.iloc[:, 0].unique(),
        item_ids=train_item_data["item_id"].unique(),
        embedding_size=embedding_size,
    )
    match_model.set_embeddings(
        user_embeddings=user_embeddings, item_embeddings=item_embeddings
    )

    export_path = f"{TRAIN_DIR}/{ENV_SHORT_NAME}/{run_id}/model"
    tf.keras.models.save_model(match_model, export_path)
    mlflow.log_artifacts(export_path, "model")

    logger.info(f"Model and embeddings saved at {export_path}")


def train(
    experiment_name: str = typer.Option(..., help="MLFlow experiment name"),
    config_file_name: str = typer.Option(
        ..., help="Name of the config file containing feature informations"
    ),
    batch_size: int = typer.Option(..., help="Batch size of training"),
    embedding_size: int = typer.Option(..., help="Item & User embedding size"),
    seed: int = typer.Option(None, help="Seed to fix randomness in pipeline"),
    training_table_name: str = typer.Option(
        "recommendation_training_data", help="BigQuery table containing training data"
    ),
    validation_table_name: str = typer.Option(
        "recommendation_validation_data",
        help="BigQuery table containing validation data",
    ),
    run_name: str = typer.Option(None, help="Name of the MLflow run if set"),
):
    setup_gpu_environment()
    tf.random.set_seed(seed)
    run_id = initialize_mlflow(experiment_name, run_name)

    (
        user_features_config,
        item_features_config,
        input_prediction_feature,
        training_options,
    ) = load_features(config_file_name)

    user_columns = with_id_column(
        get_input_columns(user_features_config), input_prediction_feature
    )
    item_columns = get_input_columns(item_features_config)

    train_data, validation_data, train_user_data, train_item_data = load_datasets(
        training_table_name,
        validation_table_name,
        user_columns=user_columns,
        item_columns=item_columns,
        input_prediction_feature=input_prediction_feature,
    )

    train_dataset, validation_dataset, user_dataset, item_dataset = build_tf_datasets(
        train_data, validation_data, train_user_data, train_item_data, batch_size
    )
    log_mlflow_params(
        config_file_name=config_file_name,
        training_options=training_options,
        extra_params={
            "embedding_size": embedding_size,
            "batch_size": batch_size,
            "user_count": len(train_user_data),
            "user_feature_count": len(user_features_config.keys()),
            "item_count": len(train_item_data),
            "item_feature_count": len(item_features_config.keys()),
        },
    )

    pretrained_vectors = load_pretrained_vectors(
        {**user_features_config, **item_features_config}, train_data
    )

    logger.info("Create Model")
    two_tower_model = TwoTowersModel(
        data=train_data,
        user_features_config=user_features_config,
        item_features_config=item_features_config,
        user_columns=user_columns,
        item_columns=item_columns,
        embedding_size=embedding_size,
        pretrained_vectors=pretrained_vectors,
        temperature=training_options["temperature"],
        remove_accidental_hits=training_options["remove_accidental_hits"],
    )

    logger.info("Training Model")
    training_steps = max(
        (len(train_data) // training_options["epoch_count_per_shuffle"]) // batch_size,
        1,
    )
    validation_steps = max(len(validation_data) // batch_size, 1)
    train_two_tower_model(
        train_dataset,
        validation_dataset,
        two_tower_model,
        training_steps=training_steps,
        validation_steps=validation_steps,
        run_id=run_id,
        training_options=training_options,
        validation_recall=build_validation_recall(
            train_data,
            validation_data,
            train_user_data,
            train_item_data,
            user_id_column=input_prediction_feature,
            user_count=training_options["recall_user_count"],
        ),
    )

    logger.info("Compute embeddings and save Model")
    save_model_and_embeddings(
        user_dataset,
        item_dataset,
        two_tower_model,
        train_user_data,
        train_item_data,
        embedding_size,
        run_id,
    )


if __name__ == "__main__":
    typer.run(train)
