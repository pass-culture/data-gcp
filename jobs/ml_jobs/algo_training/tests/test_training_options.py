import os

os.environ["TF_USE_LEGACY_KERAS"] = "1"

import json
from collections import OrderedDict
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest
import tensorflow as tf

from two_towers_model import train
from two_towers_model.models.two_towers_model import (
    TwoTowersModel,
    get_input_columns,
)
from two_towers_model.utils.callbacks import recall_from_embeddings

CONFIG_PATH = Path(__file__).parents[1] / "two_towers_model/configs"
USER_CONFIG = OrderedDict(
    [
        ("user_id", {"type": "string", "embedding_size": 4}),
        ("booking_cnt", {"type": "int", "embedding_size": 1}),
    ]
)
ITEM_CONFIG = OrderedDict([("item_id", {"type": "string", "embedding_size": 4})])


def load_config(name: str) -> OrderedDict:
    with open(CONFIG_PATH / f"{name}.json") as config_file:
        return json.load(config_file, object_pairs_hook=OrderedDict)


def make_data(n_rows: int, seed: int) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    user_ids = [f"user{i}" for i in rng.integers(0, 8, n_rows)]
    return pd.DataFrame(
        {
            "user_id": user_ids,
            "booking_cnt": [int(user_id[4:]) for user_id in user_ids],
            "item_id": [f"item{i}" for i in rng.integers(0, 6, n_rows)],
        }
    ).pipe(train.compute_candidate_sampling_probabilities)


def make_model(data: pd.DataFrame, **kwargs) -> TwoTowersModel:
    model = TwoTowersModel(
        data=data,
        user_features_config=USER_CONFIG,
        item_features_config=ITEM_CONFIG,
        user_columns=list(USER_CONFIG),
        item_columns=list(ITEM_CONFIG),
        embedding_size=4,
        **kwargs,
    )
    model.set_task()
    return model


def to_dataset(data: pd.DataFrame, batch_size: int) -> tf.data.Dataset:
    return tf.data.Dataset.from_tensor_slices(
        train.convert_df_to_tensor_dict(data)
    ).batch(batch_size)


def test_training_options_default_to_the_current_training():
    options = train.get_training_options({})

    assert options == train.DEFAULT_TRAINING_OPTIONS
    assert options["learning_rate"] == 0.1
    assert options["epoch_count_per_shuffle"] == 5
    assert options["lr_schedule"] == "plateau"


def test_training_options_override_defaults():
    options = train.get_training_options({"learning_rate": 0.01, "epochs": 5})

    assert options["learning_rate"] == 0.01
    assert options["epochs"] == 5
    assert options["temperature"] == 0.05


@pytest.mark.parametrize(
    "options", [{"learning_rte": 0.01}, {"lr_schedule": "exponential"}]
)
def test_training_options_reject_typos(options):
    with pytest.raises(ValueError):
        train.get_training_options(options)


def test_step_schedule_divides_the_learning_rate_at_each_pass():
    options = train.get_training_options(
        {"learning_rate": 0.003, "lr_schedule": "step", "lr_decay_per_pass": 0.1}
    )
    schedule = train.get_learning_rate(options, steps_per_epoch=10)

    # 5 epochs of 10 steps per pass
    rates = [float(schedule(step)) for step in (0, 49, 50, 99, 100)]

    assert rates == pytest.approx([3e-3, 3e-3, 3e-4, 3e-4, 3e-5])


@pytest.mark.parametrize("config_file", sorted(CONFIG_PATH.glob("*.json")))
def test_every_config_has_valid_training_options(config_file):
    config = load_config(config_file.stem)

    train.get_training_options(config.get("training", {}))


def test_user_id_comes_first_without_user_id_feature():
    user_config = load_config("gemma-user-history-no-uid-p64")["user_embedding_layers"]
    feature_columns = get_input_columns(user_config)

    user_columns = train.with_id_column(feature_columns, "user_id")

    assert feature_columns[0] != "user_id"
    assert user_columns[0] == "user_id"
    assert sorted(user_columns) == sorted(feature_columns)
    assert train.with_id_column(["user_age"], "user_id") == ["user_id", "user_age"]


def test_load_datasets_keeps_user_id_first_and_shuffles_validation():
    data = make_data(n_rows=50, seed=0)[["booking_cnt", "user_id", "item_id"]]
    with patch.object(train, "read_from_gcs", return_value=data):
        train_data, validation_data, train_user_data, _ = train.load_datasets(
            "train",
            "validation",
            user_columns=train.with_id_column(["booking_cnt", "user_id"], "user_id"),
            item_columns=["item_id"],
            input_prediction_feature="user_id",
        )

    assert train_user_data.columns[0] == "user_id"
    assert train_user_data["user_id"].is_unique
    assert sorted(validation_data["user_id"]) == sorted(data["user_id"])
    assert list(validation_data["user_id"]) != list(train_data["user_id"])


def test_epoch_loss_is_the_mean_of_the_batch_losses():
    data = make_data(n_rows=24, seed=0)
    model = make_model(data)
    model.compile(optimizer=tf.keras.optimizers.Adam(0.01))
    dataset = to_dataset(data, batch_size=8)

    logs = model.evaluate(dataset, return_dict=True, verbose=0)
    batch_losses = [
        float(model.compute_loss(batch, training=False)) for batch in dataset
    ]

    np.testing.assert_allclose(logs["epoch_loss"], np.mean(batch_losses), rtol=1e-5)
    np.testing.assert_allclose(logs["loss"], batch_losses[-1], rtol=1e-5)


def test_remove_accidental_hits_lowers_the_loss_of_repeated_items():
    data = make_data(n_rows=16, seed=0).assign(item_id="item0")
    features = train.convert_df_to_tensor_dict(data)

    loss = make_model(data).compute_loss(features)
    loss_without_hits = make_model(data, remove_accidental_hits=True).compute_loss(
        features
    )

    assert float(loss_without_hits) < float(loss)


def test_recall_from_embeddings_removes_items_seen_in_training():
    item_ids = np.array(["a", "b", "c"])
    item_embeddings = np.eye(3, dtype="float32")
    # user1 prefers a then b, but saw a in training: its top 1 is b
    user_embeddings = np.array([[0.9, 0.5, 0.0], [1.0, 0.0, 0.1]], dtype="float32")
    validation_pairs = pd.DataFrame(
        {"user_id": ["user1", "user2"], "item_id": ["b", "c"]}
    )
    train_pairs = pd.DataFrame({"user_id": ["user1"], "item_id": ["a"]})

    recall = recall_from_embeddings(
        user_embeddings,
        np.array(["user1", "user2"]),
        item_embeddings,
        item_ids,
        validation_pairs,
        train_pairs,
        k=1,
    )

    assert recall == pytest.approx(0.5)


@pytest.mark.parametrize(
    "options",
    [
        {"epochs": 2, "monitor": "val_recall_at_50"},
        {
            "epochs": 2,
            "epoch_count_per_shuffle": 1,
            "lr_schedule": "step",
            "monitor": "val_recall_at_50",
        },
        {
            "epochs": 2,
            "lr_schedule": "cosine",
            "warmup_ratio": 0.5,
            "monitor": "val_recall_at_50",
        },
    ],
)
def test_training_logs_validation_recall_and_learning_rate(options):
    train_data, validation_data = make_data(64, seed=0), make_data(32, seed=1)
    model = make_model(train_data)
    validation_recall = train.build_validation_recall(
        train_data,
        validation_data,
        train_user_data=train_data.drop_duplicates("user_id"),
        train_item_data=train_data.drop_duplicates("item_id"),
        user_id_column="user_id",
        user_count=5,
    )

    with (
        patch("two_towers_model.utils.callbacks.mlflow") as mlflow,
        patch("two_towers_model.utils.callbacks.connect_remote_mlflow"),
    ):
        history = train.train_two_tower_model(
            to_dataset(train_data, batch_size=16),
            to_dataset(validation_data, batch_size=16),
            model,
            training_steps=2,
            validation_steps=2,
            run_id="run",
            training_options=train.get_training_options(options),
            validation_recall=validation_recall,
        )

    assert len(validation_recall.user_ids) == 5
    recalls = history.history["val_recall_at_50"]
    assert len(recalls) == 2
    assert all(0 <= recall <= 1 for recall in recalls)
    epoch_logs = [call.args[0] for call in mlflow.log_metrics.call_args_list]
    assert all(
        {"learning_rate", "val_recall_at_50", "val_epoch_loss"} <= set(logs)
        for logs in epoch_logs
    )
