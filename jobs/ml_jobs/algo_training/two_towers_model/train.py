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
from two_towers_model.models.two_towers_model import TwoTowersModel
from two_towers_model.preprocess import fill_missing_vectors
from two_towers_model.utils.callbacks import MLFlowLogging
from two_towers_model.utils.evaluate import eval_embeddings_table
from two_towers_model.utils.export import export_tower, export_weights
from two_towers_model.utils.logging import (
    get_git_current_branch,
    get_git_current_commit,
)

N_EPOCHS = 100
EPOCH_COUNT_PER_SHUFFLE = 5
MIN_DELTA = 0.001
# Epochs (each 1 / EPOCH_COUNT_PER_SHUFFLE of the data) without val_loss improvement
# before halving the learning rate / stopping; per config in "training"
LR_PATIENCE = 2
EARLY_STOPPING_PATIENCE = 10
LEARNING_RATE = 0.1
VERBOSE = 2


def setup_gpu_environment():
    """Sets up the GPU environment."""
    if not tf.config.list_physical_devices("GPU"):
        raise Exception("No Cuda device found")

    physical_devices = tf.config.list_physical_devices("GPU")
    for gpu in physical_devices:
        tf.config.experimental.set_memory_growth(gpu, True)
    tf.config.experimental.enable_tensor_float_32_execution(False)


def load_features(config_file_name: str):
    """Loads feature configurations from the specified JSON file."""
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
    )


def load_training_options(config_file_name: str) -> dict:
    """Optional "training" block of the feature config, e.g.
    {"remove_accidental_hits": true, "bidirectional_loss": true, "user_logq_beta": 1.0}.
    Also "learning_rate" (Adam, initial) and "epochs" (maximum number of epochs, each
    1 / EPOCH_COUNT_PER_SHUFFLE of the data; early stopping may end sooner).
    Also "item_logq_beta" (default 1.0) and "loss_lambda" (weight of user -> item in
    the bidirectional loss, default 0.5).
    Also "lr_patience" (epochs without val_loss improvement before halving the
    learning rate, default LR_PATIENCE), "early_stopping_patience" (before stopping,
    default EARLY_STOPPING_PATIENCE) and "min_delta" (smallest improvement counted,
    default MIN_DELTA), "monitor" (metric they watch: "val_loss", the last validation
    batch's loss as Keras logs it, the default; or "val_epoch_loss", its mean over
    the validation batches), "user_weight_power" (weight of each training click by its
    user's activity, n_u ** -power normalised to mean 1, default 0 = unweighted; see
    user_sample_weights), "share_last_dense" (both towers end with the same Dense
    layer, default False; see TwoTowersModel).
    Absent keys keep the defaults (False, False, 1.0, LEARNING_RATE, N_EPOCHS)."""
    with open(
        f"{MODEL_DIR}/{CONFIGS_PATH}/{config_file_name}.json",
        mode="r",
        encoding="utf-8",
    ) as config_file:
        options = json.load(config_file).get("training", {})
    return {
        "remove_accidental_hits": bool(options.get("remove_accidental_hits", False)),
        "bidirectional_loss": bool(options.get("bidirectional_loss", False)),
        "user_logq_beta": float(options.get("user_logq_beta", 1.0)),
        "item_logq_beta": float(options.get("item_logq_beta", 1.0)),
        "loss_lambda": float(options.get("loss_lambda", 0.5)),
        "learning_rate": float(options.get("learning_rate", LEARNING_RATE)),
        "epochs": int(options.get("epochs", N_EPOCHS)),
        "lr_patience": int(options.get("lr_patience", LR_PATIENCE)),
        "early_stopping_patience": int(
            options.get("early_stopping_patience", EARLY_STOPPING_PATIENCE)
        ),
        "min_delta": float(options.get("min_delta", MIN_DELTA)),
        "monitor": str(options.get("monitor", "val_loss")),
        "user_weight_power": float(options.get("user_weight_power", 0.0)),
        "share_last_dense": bool(options.get("share_last_dense", False)),
    }


def is_vector_column(column: pd.Series) -> bool:
    """Whether a column holds one array per row (a precomputed embedding).

    >>> is_vector_column(pd.Series([np.zeros(3), np.ones(3)]))
    True
    >>> is_vector_column(pd.Series(["a", "b"]))
    False
    """
    return (
        column.dtype == "object"
        and len(column) > 0
        and isinstance(column.iloc[0], (np.ndarray, list))
    )


def convert_df_to_tensor_dict(df: pd.DataFrame) -> dict[str, tf.Tensor]:
    features_dict = {}

    for column in df.columns:
        if is_vector_column(df[column]):
            # precomputed embedding: one array per row -> (rows, dims) matrix
            features_dict[column] = np.stack(df[column].to_numpy()).astype(np.float32)
        elif df[column].dtype == "object":
            features_dict[column] = df[column].astype(str).values
        else:
            features_dict[column] = df[column].values
    return features_dict


def input_columns(features_config: dict) -> list[str]:
    """Data columns a tower's config reads, in order, without duplicates: each
    feature's own column, or the "input" column of a vector_lookup feature (its
    vectors come from a separate table, see load_vector_tables).

    >>> input_columns({"item_id": {"type": "string"},
    ...     "item_metadata_embedding": {"type": "vector_lookup", "input": "item_id"},
    ...     "min_price": {"type": "int"}})
    ['item_id', 'min_price']
    """
    columns = []
    for name, layer in features_config.items():
        column = layer.get("input", name) if layer["type"] == "vector_lookup" else name
        if column not in columns:
            columns.append(column)
    return columns


def vector_table_arrays(
    table: pd.DataFrame, feature: str, key: str, input_dim: int
) -> tuple[np.ndarray, np.ndarray]:
    """(ids, vectors) of one vector_lookup feature from its table: ids from the `key`
    column, vectors cut to `input_dim` (missing or empty vectors -> zeros).

    >>> table = pd.DataFrame({"item_id": ["a", "b"], "v": [[1.0, 2.0, 3.0], []]})
    >>> ids, vectors = vector_table_arrays(table, "v", "item_id", 2)
    >>> ids.tolist(), vectors.tolist()
    (['a', 'b'], [[1.0, 2.0], [0.0, 0.0]])
    """
    filled = fill_missing_vectors(table[feature], input_dim)
    vectors = np.stack([np.asarray(v, dtype=np.float32)[:input_dim] for v in filled])
    return table[key].astype(str).to_numpy(), vectors


def load_vector_tables(features_config: dict, table_name: str) -> dict:
    """Tables of the vector_lookup features of a config: {feature: (ids, vectors)}.
    Empty when the config has none; the table must then be given."""
    lookups = {
        name: layer
        for name, layer in features_config.items()
        if layer["type"] == "vector_lookup"
    }
    if not lookups:
        return {}
    if not table_name:
        raise ValueError(
            f"Features {list(lookups)} are vector_lookup: pass --item-vector-table-name"
        )
    keys = {layer.get("input", name) for name, layer in lookups.items()}
    table = read_from_gcs(
        storage_path=STORAGE_PATH,
        table_name=table_name,
        columns=sorted(keys) + list(lookups),
    )
    logger.info(f"Loaded {len(table)} rows of vector table {table_name}")
    return {
        name: vector_table_arrays(
            table, name, layer.get("input", name), layer.get("input_dim", 128)
        )
        for name, layer in lookups.items()
    }


def with_id_column(feature_columns: list[str], id_column: str) -> list[str]:
    """The id column first, then the features (without the id if it is one).

    >>> with_id_column(["user_age", "user_id"], "user_id")
    ['user_id', 'user_age']
    >>> with_id_column(["user_age"], "user_id")
    ['user_id', 'user_age']
    """
    return [id_column] + [col for col in feature_columns if col != id_column]


def user_sample_weights(user_ids: pd.Series, power: float) -> np.ndarray:
    """Weight of each row: n_u ** -power, n_u = the user's number of rows, normalised
    so that the mean weight is 1 (same loss scale). power 0: all ones; 0.5:
    1 / sqrt(clicks), a user with 100 clicks counts for 10 rows, not 100; 1: every
    user counts the same in total.

    >>> w = user_sample_weights(pd.Series(["a"] + ["b"] * 100), 0.5)
    >>> round(float(w.mean()), 6), round(float(w[0] / w[1]), 6)
    (1.0, 10.0)
    >>> user_sample_weights(pd.Series(["a", "b", "b"]), 0.0).tolist()
    [1.0, 1.0, 1.0]
    """
    counts = user_ids.map(user_ids.value_counts()).to_numpy(dtype=np.float64)
    weights = counts ** -float(power)
    return (weights / weights.mean()).astype(np.float32)


def load_datasets(
    training_table_name: str,
    validation_table_name: str,
    user_columns: list[str],
    item_columns: list[str],
    input_prediction_feature: str,
    user_weight_power: float = 0.0,
):
    """Loads and prepares training and validation datasets.

    user_weight_power > 0: adds a `sample_weight` column to the training data (see
    user_sample_weights). Validation stays unweighted: its loss is the plain one,
    comparable across configs."""
    logger.info("Loading & processing datasets")

    # The user id is always kept, first, even when it is not a feature of the user
    # tower: final embeddings (MatchModel), log-Q and accidental hits use it.
    user_data_columns = with_id_column(user_columns, input_prediction_feature)
    raw_train_data = read_from_gcs(
        storage_path=STORAGE_PATH, table_name=training_table_name
    )
    train_data = raw_train_data[user_data_columns + item_columns].pipe(
        compute_candidate_sampling_probabilities
    )
    if user_weight_power > 0:
        train_data["sample_weight"] = user_sample_weights(
            train_data[input_prediction_feature], user_weight_power
        )

    validation_data = read_from_gcs(
        storage_path=STORAGE_PATH, table_name=validation_table_name
    )[user_data_columns + item_columns].pipe(compute_candidate_sampling_probabilities)

    train_user_data = latest_feature_rows(
        raw_train_data, user_data_columns, key=input_prediction_feature
    )
    train_item_data = latest_feature_rows(raw_train_data, item_columns, key="item_id")

    return train_data, validation_data, train_user_data, train_item_data


def latest_feature_rows(
    data: pd.DataFrame, columns: list[str], key: str
) -> pd.DataFrame:
    """One row of features per key, used for the final embeddings.

    With features at the date of each event (an event_date column), an id has several
    feature values: keep its most recent ones. Without it, keep the first row.

    >>> data = pd.DataFrame(
    ...     {"item_id": ["a", "a", "b"], "price": [10, 12, 5],
    ...      "event_date": ["2026-01-01", "2026-02-01", "2026-01-15"]}
    ... )
    >>> latest_feature_rows(data, ["item_id", "price"], key="item_id").to_dict("list")
    {'item_id': ['a', 'b'], 'price': [12, 5]}
    >>> latest_feature_rows(data.drop(columns="event_date"), ["item_id", "price"], key="item_id")["price"].tolist()
    [10, 5]
    """
    if "event_date" in data.columns:
        data = data.sort_values("event_date", ascending=False, kind="stable")
    return data[columns].drop_duplicates(subset=[key]).reset_index(drop=True)


def compute_candidate_sampling_probabilities(data: pd.DataFrame):
    """Share of the rows of each item (log-Q of the user -> item softmax) and of each
    user (log-Q of the item -> user softmax, used by the bidirectional loss)."""
    item_share = data["item_id"].value_counts(normalize=True).to_dict()
    user_share = data["user_id"].value_counts(normalize=True).to_dict()
    return data.assign(
        **{
            "candidate_sampling_probability": data["item_id"]
            .map(item_share)
            .astype("float32"),
            "user_sampling_probability": data["user_id"]
            .map(user_share)
            .astype("float32"),
        }
    )


def build_tf_datasets(
    train_data, validation_data, train_user_data, train_item_data, batch_size
):
    """Builds TensorFlow datasets for training and evaluation.

    The data stays in CPU memory: from_tensor_slices turns each whole column into one
    tensor, placed on the GPU by default, where the training data (vectors included)
    does not fit next to the model. Batches are copied to the GPU as they are used.
    """
    logger.info("Building tf datasets")
    with tf.device("/CPU:0"):
        return _build_tf_datasets(
            train_data, validation_data, train_user_data, train_item_data, batch_size
        )


def _build_tf_datasets(
    train_data, validation_data, train_user_data, train_item_data, batch_size
):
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
    extra_params: dict,
) -> None:
    """Logs parameters and additional information to MLFlow."""
    mlflow.log_params(
        {
            "environment": ENV_SHORT_NAME,
            "learning_rate": extra_params.pop("learning_rate", LEARNING_RATE),
            "epoch_number": extra_params.pop("epochs", N_EPOCHS),
            "git_branch": get_git_current_branch(),
            **extra_params,
        }
    )
    mlflow.log_artifact(
        f"{MODEL_DIR}/{CONFIGS_PATH}/{config_file_name}.json", artifact_path="configs"
    )


def train_two_tower_model(
    train_dataset: tf.data.Dataset,
    validation_dataset: tf.data.Dataset,
    two_tower_model: TwoTowersModel,
    training_steps: int,
    validation_steps: int,
    run_id: int,
    learning_rate: float = LEARNING_RATE,
    epochs: int = N_EPOCHS,
    lr_patience: int = None,
    early_stopping_patience: int = None,
    min_delta: float = None,
    monitor: str = "val_loss",
):
    """
    Trains a two-tower model with early stopping and learning rate reduction.

    This function compiles and fits a two-tower model using the provided datasets.
    It configures the model with Adam optimizer and sets up callbacks for
    learning rate reduction, early stopping, and MLFlow logging.

    Args:
        train_dataset (tf.data.Dataset): TensorFlow dataset for training.
        validation_dataset (tf.data.Dataset): TensorFlow dataset for validation.
        two_tower_model (TwoTowersModel): The initialized two-tower model to be trained.
        training_steps (int): Number of steps per epoch during training.
        validation_steps (int): Number of steps for validation.
        run_id (str): Unique identifier for the training run, used for logging.

    Returns:
        None: The model is trained in-place.

    Note:
        In this training, we shuffle the training data every EPOCH_COUNT_PER_SHUFFLE epochs. This is done
            in order to activate the optimizer's learning rate reduction and early stopping callbacks.
    """

    # No validation on metrics during training
    two_tower_model.set_task(item_dataset=None)
    two_tower_model.compile(
        optimizer=tf.keras.optimizers.Adam(learning_rate=learning_rate)
    )

    repeated_train_dataset = train_dataset.repeat()
    two_tower_model.fit(
        repeated_train_dataset,
        epochs=epochs,
        steps_per_epoch=training_steps,
        validation_data=validation_dataset,
        validation_steps=validation_steps,
        callbacks=[
            tf.keras.callbacks.ReduceLROnPlateau(
                monitor=monitor,
                factor=0.5,
                patience=LR_PATIENCE if lr_patience is None else lr_patience,
                min_delta=MIN_DELTA if min_delta is None else min_delta,
                verbose=1,
            ),
            tf.keras.callbacks.EarlyStopping(
                monitor=monitor,
                patience=EARLY_STOPPING_PATIENCE
                if early_stopping_patience is None
                else early_stopping_patience,
                min_delta=MIN_DELTA if min_delta is None else min_delta,
                restore_best_weights=True,
                verbose=1,
            ),
            MLFlowLogging(
                export_path=f"{TRAIN_DIR}/{ENV_SHORT_NAME}/{run_id}/",
            ),
        ],
        verbose=VERBOSE,
    )


def embed_rows(
    tower: tf.keras.Model,
    data: pd.DataFrame,
    columns: list[str],
    id_column: str,
    batch_size: int,
) -> pd.DataFrame:
    """Embedding of each row of `data` by `tower`, from the feature `columns`.

    Chunk by chunk: only `batch_size` rows are turned into tensors at a time, so no
    tensor of the whole table is created (on the GPU by default, where 1.4M candidate
    items with their vectors do not fit next to the model).
    Returns the columns `id_column` (string) and `embedding` (float32 array).
    """
    features = data[columns]
    chunks = [
        tower(
            convert_df_to_tensor_dict(features.iloc[start : start + batch_size]),
            training=False,
        )
        .numpy()
        .astype(np.float32)
        for start in range(0, len(features), batch_size)
    ]
    embeddings = (
        np.concatenate(chunks) if chunks else np.zeros((0, 0), dtype=np.float32)
    )
    return pd.DataFrame(
        {
            id_column: data[id_column].astype(str).to_numpy(),
            "embedding": list(embeddings),
        }
    )


def save_eval_embeddings(
    two_tower_model: TwoTowersModel,
    user_columns: list[str],
    item_columns: list[str],
    eval_user_table_name: str,
    eval_item_table_name: str,
    batch_size: int,
    run_tag: str = None,
) -> None:
    """Embeds the evaluation users and candidate items, with their features at the
    cutoff, and stores them for evaluate.py --cutoff-eval (under runs/<run_tag>/ when
    a run tag is given)."""
    for name, tower, table_name, columns, id_column in [
        (
            "user",
            two_tower_model.user_model,
            eval_user_table_name,
            user_columns,
            "user_id",
        ),
        (
            "item",
            two_tower_model.item_model,
            eval_item_table_name,
            item_columns,
            "item_id",
        ),
    ]:
        data = read_from_gcs(storage_path=STORAGE_PATH, table_name=table_name)
        logger.info(f"Embedding {len(data)} evaluation rows of the {name} tower")
        embed_rows(tower, data, columns, id_column, batch_size).to_parquet(
            f"{STORAGE_PATH}/{eval_embeddings_table(name, run_tag)}/data.parquet"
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


def save_weights(
    two_tower_model,
    user_features_config,
    item_features_config,
    run_id,
    run_metadata=None,
):
    """Saves every weight of both towers (the MatchModel only keeps the final vectors), and
    model_manifest.json describing the model and the run (`run_metadata`)."""
    weights_path = f"{TRAIN_DIR}/{ENV_SHORT_NAME}/{run_id}/weights"
    export_weights(
        two_tower_model,
        user_features_config=user_features_config,
        item_features_config=item_features_config,
        output_dir=weights_path,
        run_metadata=run_metadata,
    )
    mlflow.log_artifacts(weights_path, "weights")
    logger.info(f"Weights, vocabularies and input layout saved at {weights_path}")


def save_towers(
    two_tower_model,
    user_features_config,
    item_features_config,
    run_id,
):
    """Saves each tower as a standalone SavedModel (serving_default + intermediates), so
    that unknown ids can be encoded and activations inspected after training."""
    towers = {
        "user_tower": (two_tower_model.user_model, user_features_config),
        "item_tower": (two_tower_model.item_model, item_features_config),
    }
    for tower_name, (tower, features_config) in towers.items():
        tower_path = f"{TRAIN_DIR}/{ENV_SHORT_NAME}/{run_id}/{tower_name}"
        export_tower(tower, features_config, tower_path)
        mlflow.log_artifacts(tower_path, tower_name)
        logger.info(f"{tower_name} saved at {tower_path}")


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
    export_weights_to_mlflow: bool = typer.Option(
        True,
        "--export-weights/--no-export-weights",
        help="Also log every weight of both towers, their vocabularies and the input "
        "layout to MLflow (weights/, ~340 MB for the prod model)",
    ),
    export_towers_to_mlflow: bool = typer.Option(
        True,
        "--export-towers/--no-export-towers",
        help="Also log each tower as a standalone SavedModel to MLflow (user_tower/, "
        "item_tower/), with an `intermediates` signature exposing every layer's output",
    ),
    eval_user_table_name: str = typer.Option(
        None,
        help="Evaluation users with their features at the cutoff (preprocessed, user "
        "tower only); with --eval-item-table-name, their embeddings are stored for "
        "evaluate.py --cutoff-eval",
    ),
    eval_item_table_name: str = typer.Option(
        None,
        help="Candidate items with their features at the cutoff (preprocessed, item "
        "tower only)",
    ),
    run_tag: str = typer.Option(
        None,
        help="Tag of this run when several runs share the same STORAGE_PATH (fan-out "
        "of configs): its evaluation embeddings go to runs/<run_tag>/",
    ),
    item_vector_table_name: str = typer.Option(
        None,
        help="Table of the vector_lookup features (one row per item: item_id and the "
        "vector columns, e.g. two_tower_item_vector exported to <STORAGE_PATH>/"
        "item_vectors); required when the config has vector_lookup features",
    ),
):
    setup_gpu_environment()
    tf.random.set_seed(seed)
    run_id = initialize_mlflow(experiment_name, run_name)

    user_features_config, item_features_config, input_prediction_feature = (
        load_features(config_file_name)
    )

    training_options = load_training_options(config_file_name)
    # Data columns read by each tower (a vector_lookup feature reads its "input")
    user_columns = input_columns(user_features_config)
    item_columns = input_columns(item_features_config)
    vector_tables = load_vector_tables(
        {**user_features_config, **item_features_config}, item_vector_table_name
    )

    train_data, validation_data, train_user_data, train_item_data = load_datasets(
        training_table_name,
        validation_table_name,
        user_columns=user_columns,
        item_columns=item_columns,
        input_prediction_feature=input_prediction_feature,
        user_weight_power=training_options["user_weight_power"],
    )

    train_dataset, validation_dataset, user_dataset, item_dataset = build_tf_datasets(
        train_data, validation_data, train_user_data, train_item_data, batch_size
    )
    log_mlflow_params(
        config_file_name=config_file_name,
        extra_params={
            "embedding_size": embedding_size,
            "batch_size": batch_size,
            "user_count": len(train_user_data),
            "user_feature_count": len(user_features_config.keys()),
            "item_count": len(train_item_data),
            "item_feature_count": len(item_features_config.keys()),
            "epoch_count_per_shuffle": EPOCH_COUNT_PER_SHUFFLE,
            **training_options,
        },
    )

    logger.info("Create Model")
    two_tower_model = TwoTowersModel(
        data=train_data,
        user_features_config=user_features_config,
        item_features_config=item_features_config,
        user_columns=user_columns,
        item_columns=item_columns,
        embedding_size=embedding_size,
        remove_accidental_hits=training_options["remove_accidental_hits"],
        bidirectional_loss=training_options["bidirectional_loss"],
        user_logq_beta=training_options["user_logq_beta"],
        item_logq_beta=training_options["item_logq_beta"],
        loss_lambda=training_options["loss_lambda"],
        vector_tables=vector_tables,
        user_weight_power=training_options["user_weight_power"],
        share_last_dense=training_options["share_last_dense"],
    )

    logger.info("Training Model")
    training_steps = max((len(train_data) // EPOCH_COUNT_PER_SHUFFLE) // batch_size, 1)
    validation_steps = max(len(validation_data) // batch_size, 1)
    train_two_tower_model(
        train_dataset,
        validation_dataset,
        two_tower_model,
        training_steps=training_steps,
        validation_steps=validation_steps,
        run_id=run_id,
        learning_rate=training_options["learning_rate"],
        epochs=training_options["epochs"],
        lr_patience=training_options["lr_patience"],
        early_stopping_patience=training_options["early_stopping_patience"],
        min_delta=training_options["min_delta"],
        monitor=training_options["monitor"],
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
    if export_weights_to_mlflow:
        logger.info("Save weights")
        save_weights(
            two_tower_model,
            user_features_config,
            item_features_config,
            run_id,
            run_metadata={
                "training": {
                    "batch_size": batch_size,
                    "embedding_size": embedding_size,
                    "optimizer": "adam",
                    "learning_rate": training_options["learning_rate"],
                    "epochs": training_options["epochs"],
                    "epoch_count_per_shuffle": EPOCH_COUNT_PER_SHUFFLE,
                },
                "provenance": {
                    "run_id": run_id,
                    "env": ENV_SHORT_NAME,
                    "experiment_name": experiment_name,
                    "config_file": config_file_name,
                    "git_branch": get_git_current_branch(),
                    "git_commit": get_git_current_commit(),
                    "training_data_uri": f"{STORAGE_PATH}/{training_table_name}",
                },
            },
        )
    if export_towers_to_mlflow:
        logger.info("Save towers")
        save_towers(two_tower_model, user_features_config, item_features_config, run_id)
    if eval_user_table_name and eval_item_table_name:
        logger.info("Embed the evaluation users and candidate items")
        save_eval_embeddings(
            two_tower_model,
            user_columns,
            item_columns,
            eval_user_table_name,
            eval_item_table_name,
            batch_size,
            run_tag=run_tag,
        )


if __name__ == "__main__":
    typer.run(train)
