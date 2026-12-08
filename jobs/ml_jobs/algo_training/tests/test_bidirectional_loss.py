import os
from collections import OrderedDict

os.environ["TF_USE_LEGACY_KERAS"] = "1"

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import tensorflow as tf  # noqa: E402

from two_towers_model.models.two_towers_model import (  # noqa: E402
    TEMPERATURE,
    TwoTowersModel,
    item_to_user_loss,
)
from two_towers_model.train import (  # noqa: E402
    compute_candidate_sampling_probabilities,
    convert_df_to_tensor_dict,
)
from two_towers_model.utils.export import build_manifest  # noqa: E402

CE = tf.keras.losses.CategoricalCrossentropy(
    from_logits=True, reduction=tf.keras.losses.Reduction.SUM_OVER_BATCH_SIZE
)


def numpy_item_to_user(users, items, p_user, temperature, beta, user_ids=None):
    scores = items @ users.T / temperature - beta * np.log(np.clip(p_user, 1e-6, 1))
    if user_ids is not None:
        same = np.equal.outer(user_ids, user_ids) & ~np.eye(len(user_ids), dtype=bool)
        scores = np.where(same, scores - 1e9, scores)
    log_softmax = scores - np.log(np.exp(scores).sum(axis=1, keepdims=True))
    return -np.mean(np.diag(log_softmax))


def test_item_to_user_loss_matches_formula():
    rng = np.random.default_rng(0)
    users = rng.normal(size=(4, 3)).astype(np.float32)
    items = rng.normal(size=(4, 3)).astype(np.float32)
    users /= np.linalg.norm(users, axis=1, keepdims=True)
    items /= np.linalg.norm(items, axis=1, keepdims=True)
    p_user = np.float32([0.5, 0.25, 0.125, 0.5])
    user_ids = np.array(["u1", "u2", "u3", "u1"])
    for beta, ids in [(1.0, None), (0.5, None), (1.0, user_ids)]:
        got = item_to_user_loss(
            user_embeddings=tf.constant(users),
            item_embeddings=tf.constant(items),
            user_sampling_probability=tf.constant(p_user),
            temperature=0.5,
            loss=CE,
            user_ids=None if ids is None else tf.constant(ids),
            user_logq_beta=beta,
        )
        expected = numpy_item_to_user(users, items, p_user, 0.5, beta, ids)
        np.testing.assert_allclose(float(got), expected, rtol=1e-4)


def test_bidirectional_loss_weights_both_directions_with_lambda():
    data = pd.DataFrame(
        {
            "user_id": ["u1", "u2", "u3", "u1"],
            "item_id": ["a", "b", "c", "d"],
        }
    ).pipe(compute_candidate_sampling_probabilities)
    np.testing.assert_allclose(
        data["user_sampling_probability"], [0.5, 0.25, 0.25, 0.5]
    )
    config = OrderedDict([("user_id", {"type": "string", "embedding_size": 4})])
    item_config = OrderedDict([("item_id", {"type": "string", "embedding_size": 4})])
    model = TwoTowersModel(
        data=data,
        user_features_config=config,
        item_features_config=item_config,
        user_columns=["user_id"],
        item_columns=["item_id"],
        embedding_size=3,
        bidirectional_loss=True,
        user_logq_beta=1.0,
        loss_lambda=0.75,
    )
    model.set_task()
    features = convert_df_to_tensor_dict(data)

    total = float(model.compute_loss(features, training=False))
    model._bidirectional_loss = False
    user_to_item = float(model.compute_loss(features, training=False))
    item_to_user = float(
        item_to_user_loss(
            user_embeddings=model.user_model({"user_id": features["user_id"]}),
            item_embeddings=model.item_model({"item_id": features["item_id"]}),
            user_sampling_probability=features["user_sampling_probability"],
            temperature=TEMPERATURE,
            loss=model.task._loss,
        )
    )
    np.testing.assert_allclose(
        total, 0.75 * user_to_item + 0.25 * item_to_user, rtol=1e-5
    )

    model._bidirectional_loss = True
    task = build_manifest(model, config, item_config)["task"]
    assert task["bidirectional"] is True
    assert task["user_logq_beta"] == 1.0
    assert task["loss_lambda"] == 0.75


def test_loss_lambda_outside_range_is_rejected():
    data = pd.DataFrame({"user_id": ["u1"], "item_id": ["a"]})
    config = OrderedDict([("user_id", {"type": "string", "embedding_size": 2})])
    item_config = OrderedDict([("item_id", {"type": "string", "embedding_size": 2})])
    for bad in (0.4, 1.1):
        try:
            TwoTowersModel(
                data=data,
                user_features_config=config,
                item_features_config=item_config,
                user_columns=["user_id"],
                item_columns=["item_id"],
                embedding_size=2,
                loss_lambda=bad,
            )
        except ValueError:
            continue
        raise AssertionError(f"loss_lambda={bad} was accepted")


def test_item_logq_beta_scales_the_item_correction():
    # beta_i = 0 removes the item log-Q correction: equal to the loss with p = 1.
    data = pd.DataFrame(
        {"user_id": ["u1", "u2", "u3"], "item_id": ["a", "b", "a"]}
    ).pipe(compute_candidate_sampling_probabilities)
    config = OrderedDict([("user_id", {"type": "string", "embedding_size": 4})])
    item_config = OrderedDict([("item_id", {"type": "string", "embedding_size": 4})])
    model = TwoTowersModel(
        data=data,
        user_features_config=config,
        item_features_config=item_config,
        user_columns=["user_id"],
        item_columns=["item_id"],
        embedding_size=3,
        item_logq_beta=0.0,
    )
    model.set_task()
    features = convert_df_to_tensor_dict(data)
    without_correction = float(model.compute_loss(features, training=False))
    features_p1 = {**features, "candidate_sampling_probability": np.ones(3, np.float32)}
    model._item_logq_beta = 1.0
    np.testing.assert_allclose(
        without_correction,
        float(model.compute_loss(features_p1, training=False)),
        rtol=1e-5,
    )
