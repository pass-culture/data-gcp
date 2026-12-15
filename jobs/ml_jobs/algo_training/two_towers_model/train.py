import os

################################  To use Keras 2 instead of 3  ################################
# See [TensorFlow + Keras 2 backwards compatibility section](https://keras.io/getting_started/)
os.environ["TF_USE_LEGACY_KERAS"] = "1"
###############################################################################################

import json
import subprocess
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
from two_towers_model.models.two_towers_model import TEMPERATURE, TwoTowersModel
from two_towers_model.utils.callbacks import LinearWarmup, MLFlowLogging
from two_towers_model.utils.export import export_two_tower_model
from two_towers_model.utils.k_core import distinct_pairs, k_core
from two_towers_model.utils.logging import get_git_current_branch

N_EPOCHS = 200  # ceiling only: early stopping (val_epoch_loss) ends runs before
EPOCH_COUNT_PER_SHUFFLE = 5
MIN_DELTA = 0.001  # for an in-batch softmax; see scaled_min_delta
# One seed for the uniform negatives of the validation set (Mixed Negative Sampling):
# drawn once, every epoch and every run on the same data scores the same negatives
VALIDATION_NEGATIVES_SEED = 42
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


# Options of the config's optional "training" section; defaults = historical values
TRAINING_DEFAULTS = {
    "learning_rate": LEARNING_RATE,
    "temperature": TEMPERATURE,
    "remove_accidental_hits": False,
    # linear ramp of the learning rate over the first epochs (0: none)
    "warmup_epochs": 0.0,
    # Learnable (or annealed) temperature: only with enough user features to tell
    # users apart; otherwise a sharper softmax fits noise (see README, Training options)
    "learnable_temperature": False,
    # Mixed Negative Sampling: uniform negatives per positive, added to the batch's
    # candidates in training and validation (0: in-batch negatives only)
    "mixed_negative_ratio": 0,
}


def training_options(config: dict) -> dict:
    """Options of the config's "training" section, completed with TRAINING_DEFAULTS.

    >>> training_options({})["learning_rate"]
    0.1
    >>> options = training_options({"training": {"temperature": 0.2}})
    >>> options["temperature"], options["learning_rate"], options["warmup_epochs"]
    (0.2, 0.1, 0.0)
    >>> training_options({"training": {"learning_rat": 0.01}})
    Traceback (most recent call last):
    ...
    ValueError: Unknown training options ['learning_rat']: use some of ['learnable_temperature', 'learning_rate', 'mixed_negative_ratio', 'remove_accidental_hits', 'temperature', 'warmup_epochs']
    """
    options = config.get("training", {})
    unknown = sorted(set(options) - set(TRAINING_DEFAULTS))
    if unknown:
        raise ValueError(
            f"Unknown training options {unknown}: use some of {sorted(TRAINING_DEFAULTS)}"
        )
    options = {**TRAINING_DEFAULTS, **options}
    if options["warmup_epochs"] < 0:
        raise ValueError(f"warmup_epochs must be >= 0, got {options['warmup_epochs']}")
    ratio = options["mixed_negative_ratio"]
    if not isinstance(ratio, int) or isinstance(ratio, bool) or ratio < 0:
        raise ValueError(f"mixed_negative_ratio must be an integer >= 0, got {ratio}")
    return options


def scaled_min_delta(batch_size: int, mixed_negative_ratio: int) -> float:
    """min_delta of early stopping and LR reduction, scaled like the loss of a random
    model: log(#candidates) = log((1 + r) · batch_size) instead of log(batch_size).

    >>> scaled_min_delta(2048, 0)
    0.001
    >>> round(scaled_min_delta(2048, 2), 6)
    0.001144
    """
    if not mixed_negative_ratio:
        return MIN_DELTA
    candidate_count = (1 + mixed_negative_ratio) * batch_size
    return MIN_DELTA * float(np.log(candidate_count) / np.log(batch_size))


def load_training_options(config_file_name: str) -> dict:
    """Training options of a config file (see training_options)."""
    with open(
        f"{MODEL_DIR}/{CONFIGS_PATH}/{config_file_name}.json",
        mode="r",
        encoding="utf-8",
    ) as config_file:
        return training_options(json.load(config_file))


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


def convert_df_to_tensor_dict(df: pd.DataFrame) -> dict[str, tf.Tensor]:
    features_dict = {}

    for column in df.columns:
        if df[column].dtype == "object":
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
    column, vectors cut to `input_dim` (missing or short vectors -> zeros).

    >>> table = pd.DataFrame({"item_id": ["a", "b", "c"], "v": [[1.0, 2.0, 3.0], [], None]})
    >>> ids, vectors = vector_table_arrays(table, "v", "item_id", 2)
    >>> ids.tolist(), vectors.tolist()
    (['a', 'b', 'c'], [[1.0, 2.0], [0.0, 0.0], [0.0, 0.0]])
    """
    vectors = np.zeros((len(table), input_dim), dtype=np.float32)
    for row, vector in enumerate(table[feature]):
        if vector is not None and len(vector) >= input_dim:
            vectors[row] = np.asarray(vector, dtype=np.float32)[:input_dim]
    return table[key].astype(str).to_numpy(), vectors


def load_vector_tables(features_config: dict, table_name: str) -> dict:
    """Tables of the vector_lookup features of a config: {feature: (ids, vectors)},
    read from <STORAGE_PATH>/<table_name>/. Empty when the config has none."""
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
    table = read_from_gcs(storage_path=STORAGE_PATH, table_name=table_name)[
        sorted(keys) + list(lookups)
    ].drop_duplicates(subset=sorted(keys))
    logger.info(f"Loaded {len(table)} rows of vector table {table_name}")
    return {
        name: vector_table_arrays(
            table, name, layer.get("input", name), layer.get("input_dim", 128)
        )
        for name, layer in lookups.items()
    }


def id_vocabularies(
    train_data: pd.DataFrame,
    user_features_config: dict,
    item_features_config: dict,
) -> dict:
    """Vocabularies of user_id / item_id restricted to the (k_user, k_item)-core of the
    training clicks, when their config sets "min_core": the other ids get the
    unknown-id embedding, in training and at serving (the vocabulary is frozen in the
    model). Computed on the training split only. Empty when no min_core is set.

    >>> data = pd.DataFrame({"user_id": ["1", "1", "2", "2", "3"],
    ...     "item_id": ["a", "b", "a", "b", "a"]})
    >>> config = {"type": "string", "min_core": 2}
    >>> vocabularies = id_vocabularies(data, {"user_id": config}, {"item_id": config})
    >>> {name: sorted(ids) for name, ids in vocabularies.items()}
    {'user_id': ['1', '2'], 'item_id': ['a', 'b']}
    """
    k_user = user_features_config.get("user_id", {}).get("min_core")
    k_item = item_features_config.get("item_id", {}).get("min_core")
    if k_user is None and k_item is None:
        return {}
    core = k_core(distinct_pairs(train_data), k_user or 1, k_item or 1)
    vocabularies = {}
    if k_user is not None:
        vocabularies["user_id"] = pd.unique(core["user_id"])
    if k_item is not None:
        vocabularies["item_id"] = pd.unique(core["item_id"])
    for name, ids in vocabularies.items():
        logger.info(
            f"{name} vocabulary: {len(ids)} ids of the k-core "
            f"(k_user={k_user or 1}, k_item={k_item or 1}) "
            f"out of {train_data[name].nunique()}"
        )
    return vocabularies


def load_datasets(
    training_table_name: str,
    validation_table_name: str,
    user_columns: list[str],
    item_columns: list[str],
    input_prediction_feature: str,
):
    """Loads and prepares training and validation datasets.

    Also returns negative_items: one row per training item (the item columns and its
    training "candidate_sampling_probability"), the pool of the uniform negatives of
    Mixed Negative Sampling."""
    logger.info("Loading & processing datasets")

    train_data = read_from_gcs(
        storage_path=STORAGE_PATH, table_name=training_table_name
    )[user_columns + item_columns].pipe(compute_candidate_sampling_probabilities)

    validation_data = read_from_gcs(
        storage_path=STORAGE_PATH, table_name=validation_table_name
    )[user_columns + item_columns].pipe(compute_candidate_sampling_probabilities)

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

    negative_items = (
        train_data[item_columns + ["candidate_sampling_probability"]]
        .drop_duplicates(subset=["item_id"])
        .reset_index(drop=True)
    )

    return (
        train_data,
        validation_data,
        train_user_data,
        train_item_data,
        negative_items,
    )


def compute_candidate_sampling_probabilities(data: pd.DataFrame):
    dict = data["item_id"].value_counts(normalize=True).to_dict()
    return data.assign(
        **{
            "candidate_sampling_probability": data["item_id"]
            .map(dict)
            .astype("float32")
        }
    )


def add_uniform_negatives(batch: dict, ratio: int, item_count: int) -> dict:
    """Adds "negative_index" to a training batch: `ratio` indexes per row, drawn
    uniformly among the item_count rows of negative_items, fresh at every step."""
    rows = tf.shape(batch["item_id"])[0]
    return {
        **batch,
        "negative_index": tf.random.uniform(
            [rows, ratio], maxval=item_count, dtype=tf.int64
        ),
    }


def validation_negative_index(row_count: int, ratio: int, item_count: int):
    """ "negative_index" of the validation set: `ratio` uniform indexes per row, drawn
    once with VALIDATION_NEGATIVES_SEED.

    >>> index = validation_negative_index(4, 2, 10)
    >>> index.shape, bool((index == validation_negative_index(4, 2, 10)).all())
    ((4, 2), True)
    """
    return np.random.default_rng(VALIDATION_NEGATIVES_SEED).integers(
        0, item_count, size=(row_count, ratio)
    )


def build_tf_datasets(
    train_data,
    validation_data,
    train_user_data,
    train_item_data,
    batch_size,
    mixed_negative_ratio: int = 0,
    negative_item_count: int = 0,
):
    """Builds TensorFlow datasets for training and evaluation.

    With mixed_negative_ratio > 0, each batch gets a "negative_index" feature of shape
    [batch, ratio]: the uniform negatives of Mixed Negative Sampling, as rows of
    negative_items (see load_datasets). Fresh at every training step, fixed for the
    validation set."""
    logger.info("Building tf datasets")

    train_dataset = (
        tf.data.Dataset.from_tensor_slices(train_data.pipe(convert_df_to_tensor_dict))
        .cache()
        .shuffle(buffer_size=len(train_data), reshuffle_each_iteration=True)
        .batch(batch_size=batch_size)
    )
    validation_features = validation_data.pipe(convert_df_to_tensor_dict)
    if mixed_negative_ratio:
        train_dataset = train_dataset.map(
            lambda batch: add_uniform_negatives(
                batch, mixed_negative_ratio, negative_item_count
            ),
            num_parallel_calls=tf.data.AUTOTUNE,
        )
        validation_features["negative_index"] = validation_negative_index(
            len(validation_data), mixed_negative_ratio, negative_item_count
        )
    train_dataset = train_dataset.prefetch(tf.data.AUTOTUNE)

    validation_dataset = (
        tf.data.Dataset.from_tensor_slices(validation_features)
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
            "learning_rate": LEARNING_RATE,
            "epoch_number": N_EPOCHS,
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
    warmup_steps: int = 0,
    min_delta: float = MIN_DELTA,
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
        epochs=N_EPOCHS,
        steps_per_epoch=training_steps,
        validation_data=validation_dataset,
        validation_steps=validation_steps,
        callbacks=(
            [LinearWarmup(target=learning_rate, steps=warmup_steps)]
            if warmup_steps > 0
            else []
        )
        + [
            tf.keras.callbacks.ReduceLROnPlateau(
                monitor="val_epoch_loss",
                factor=0.5,
                patience=2,
                min_delta=min_delta,
                verbose=1,
            ),
            tf.keras.callbacks.EarlyStopping(
                monitor="val_epoch_loss",
                patience=10,
                min_delta=min_delta,
                restore_best_weights=True,
                verbose=1,
            ),
            MLFlowLogging(
                export_path=f"{TRAIN_DIR}/{ENV_SHORT_NAME}/{run_id}/",
            ),
        ],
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
    item_vector_table_name: str = typer.Option(
        "",
        help="Table of the vector_lookup features (one row per item: item_id and the "
        "vector columns), exported to <STORAGE_PATH>/<name>/. Required when the config "
        "has a vector_lookup feature.",
    ),
    export_towers: bool = typer.Option(
        False,
        help="Also export each tower (SavedModel), the model weights (weights.npz) and "
        "the lookup vocabularies, to the run's MLflow artifacts (export/) and to "
        "<STORAGE_PATH>/export/.",
    ),
):
    setup_gpu_environment()
    tf.random.set_seed(seed)
    run_id = initialize_mlflow(experiment_name, run_name)

    user_features_config, item_features_config, input_prediction_feature = (
        load_features(config_file_name)
    )

    # Data columns read by each tower (a vector_lookup feature reads its "input")
    user_columns = input_columns(user_features_config)
    item_columns = input_columns(item_features_config)
    vector_tables = load_vector_tables(
        {**user_features_config, **item_features_config}, item_vector_table_name
    )

    options = load_training_options(config_file_name)
    (
        train_data,
        validation_data,
        train_user_data,
        train_item_data,
        negative_items,
    ) = load_datasets(
        training_table_name,
        validation_table_name,
        user_columns=user_columns,
        item_columns=item_columns,
        input_prediction_feature=input_prediction_feature,
    )

    train_dataset, validation_dataset, user_dataset, item_dataset = build_tf_datasets(
        train_data,
        validation_data,
        train_user_data,
        train_item_data,
        batch_size,
        mixed_negative_ratio=options["mixed_negative_ratio"],
        negative_item_count=len(negative_items),
    )
    min_delta = scaled_min_delta(batch_size, options["mixed_negative_ratio"])
    vocabularies = id_vocabularies(
        train_data, user_features_config, item_features_config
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
            "min_delta": min_delta,
            **{f"{name}_vocab_size": len(ids) for name, ids in vocabularies.items()},
            # learning_rate, temperature, remove_accidental_hits (overrides the default)
            **options,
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
        vector_tables=vector_tables,
        id_vocabularies=vocabularies,
        temperature=options["temperature"],
        remove_accidental_hits=options["remove_accidental_hits"],
        learnable_temperature=options["learnable_temperature"],
        mixed_negative_ratio=options["mixed_negative_ratio"],
        negative_items=negative_items,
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
        learning_rate=options["learning_rate"],
        warmup_steps=round(options["warmup_epochs"] * training_steps),
        min_delta=min_delta,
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
    if export_towers:
        export_path = f"{TRAIN_DIR}/{ENV_SHORT_NAME}/{run_id}/export"
        export_two_tower_model(
            two_tower_model,
            train_user_data,
            train_item_data,
            user_columns,
            item_columns,
            export_path,
        )
        mlflow.log_artifacts(export_path, "export")
        subprocess.run(
            # the export folder itself, landing as <STORAGE_PATH>/export/
            ["gsutil", "-m", "cp", "-r", export_path, f"{STORAGE_PATH}/"],
            check=True,
        )
        logger.info(f"Towers and weights exported to {STORAGE_PATH}/export/")


if __name__ == "__main__":
    typer.run(train)
