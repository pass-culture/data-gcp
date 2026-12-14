from typing import Dict, Optional, Tuple

import numpy as np
import pandas as pd
import tensorflow as tf
import tensorflow_recommenders as tfrs
from loguru import logger
from recommenders.evaluation.python_evaluation import (
    catalog_coverage,
    novelty,
    precision_at_k,
    recall_at_k,
)
from tqdm import tqdm

from commons.constants import (
    ALL_USERS,
    EVALUATION_USER_NUMBER,
    LIST_K,
    STRATIFIED_USERS_PER_BUCKET,
    USER_BATCH_SIZE,
)
from commons.data_collect_queries import read_from_gcs
from two_towers_model.utils.baseline_prediction import (
    filter_predictions,
    generate_popularity_baseline,
    generate_random_baseline,
    generate_svd_baseline,
)
from two_towers_model.utils.k_core import core_bucket, core_numbers, distinct_pairs


def load_data_for_evaluation(
    storage_path: str,
    train_dataset_name: str,
    test_dataset_name: str,
) -> Dict[str, pd.DataFrame]:
    """
    Loads train and test datasets for evaluation by reading data from storage,
    keeping only necessary columns and removing duplicates.

    Args:
        storage_path (str): Path to the storage location (e.g., GCS bucket path).
        train_dataset_name (str): Name of the train dataset file.
        test_dataset_name (str): Name of the test dataset file.

    Returns:
        Dict[str, pd.DataFrame]: Dictionary with keys 'train' and 'test' containing the datasets.
    """

    list_columns_to_keep = ["user_id", "item_id"]

    logger.info("Load train")
    train_data = read_from_gcs(storage_path, train_dataset_name, parallel=False)[
        list_columns_to_keep
    ].drop_duplicates()
    logger.info(
        f"Number of unique (user, item) interactions in train data: {train_data.shape[0]}"
    )

    logger.info("Load test data")
    test_data = (
        read_from_gcs(storage_path, test_dataset_name, parallel=False)
        .astype({"user_id": str, "item_id": str})[list_columns_to_keep]
        .drop_duplicates()
    )
    logger.info(
        f"Number of unique (user, item, ) interactions in test data: {test_data.shape[0]}"
    )

    return {"train": train_data, "test": test_data}


def get_offers_to_score(test_data: pd.DataFrame) -> np.ndarray:
    """
    Get unique items to score.

    Args:
        test_data (pd.DataFrame): DataFrame containing test data with 'item_id' column.

    Returns:
        numpy array of unique items to score.
    """
    offers_to_score = test_data.item_id.unique()
    logger.info(f"Number of unique items to score: {len(offers_to_score)}")
    return offers_to_score


def stable_user_order(users) -> np.ndarray:
    """Distinct users in a pseudo-random order that is the same on every run and
    machine (sorted by a fixed hash of the id): unlike the id order, not biased towards
    old accounts, and unlike a shuffle, identical across the runs to compare.

    >>> order = stable_user_order(["u3", "u1", "u2", "u1"])
    >>> sorted(order.tolist()), order.tolist() == stable_user_order(["u2", "u1", "u3"]).tolist()
    (['u1', 'u2', 'u3'], True)
    """
    users = pd.Series(pd.unique(pd.Series(users).astype(str)))
    hashes = pd.util.hash_pandas_object(users, index=False).to_numpy()
    return users.to_numpy()[np.argsort(hashes, kind="stable")]


def sample_users(
    test_data: pd.DataFrame, n: int = EVALUATION_USER_NUMBER
) -> np.ndarray:
    """Global evaluation sample: the first n test users in stable order (all the test
    users if ALL_USERS). Same users on every run on the same test data."""
    users = stable_user_order(test_data["user_id"])
    if ALL_USERS:
        logger.info(f"Computing metrics for all users ({len(users)} users)")
        return users
    logger.info(f"Computing metrics for {min(n, len(users))} of {len(users)} users")
    return users[:n]


def stratified_users(user_buckets: pd.Series, per_bucket: int) -> np.ndarray:
    """Up to `per_bucket` users of each bucket (all of a smaller bucket), in stable
    order: every bucket gets enough users for its recall, the same on every run.

    >>> buckets = pd.Series({"u1": "core_1", "u2": "core_1", "u3": "core_1", "u4": "core_20_plus"})
    >>> sorted(pd.Series(buckets[stratified_users(buckets, 2)]).value_counts().items())
    [('core_1', 2), ('core_20_plus', 1)]
    """
    order = stable_user_order(user_buckets.index)
    ordered = user_buckets.reindex(order)
    return ordered.groupby(ordered, sort=False).head(per_bucket).index.to_numpy()


def generate_predictions(
    model,
    train_data: pd.DataFrame,
    test_data: pd.DataFrame,
    max_k: int,
    users_to_test: np.ndarray,
) -> pd.DataFrame:
    """
    Generates item recommendations for `users_to_test` (see sample_users and
    stratified_users), over the items of the test dataset, using a brute-force
    nearest-neighbor index. The recommendations are computed using the user embeddings from
    the model's user tower.

    Args:
        model: Trained Two tower retrieval model.
        train_data (pd.DataFrame): DataFrame containing train user-item interactions with at least
            'user_id' and 'item_id' columns.
        test_data (pd.DataFrame): DataFrame containing test user-item interactions with at least
            'user_id' and 'item_id' columns.
        max_k (int): Maximum number of recommendations to generate.
               This number will be augmented by 100 recommendations to account for the items that users have already interacted with in training data.
    Returns:
        pd.DataFrame: DataFrame with columns ['user_id', 'item_id', 'score'], where score represents
                        the similarity score between user and item embeddings.
    """
    # hedge against training filter
    max_k = max_k + 100

    # Get unique items to score
    offers_to_score = get_offers_to_score(test_data)

    # Get item embeddings for the corpus
    offers_to_score_embeddings = tf.cast(model.item_layer(offers_to_score), tf.float32)

    # Initialize an exact brute-force nearest-neighbor index over the item embeddings.
    logger.info("Initializing BruteForce index for item embeddings")
    brute_force = tfrs.layers.factorized_top_k.BruteForce(k=max_k)
    brute_force.index(
        candidates=offers_to_score_embeddings,
        identifiers=tf.constant(offers_to_score),
    )

    list_predictions_dict = []
    logger.info(f"Using batch size of {USER_BATCH_SIZE} users")
    for batch_start_index in tqdm(
        range(0, len(users_to_test), USER_BATCH_SIZE), mininterval=20, maxinterval=60
    ):
        # Get recommendations using the brute-force index
        batch_users = users_to_test[
            batch_start_index : batch_start_index + USER_BATCH_SIZE
        ]
        user_embeddings = model.user_layer(batch_users)
        scores, candidates = brute_force(user_embeddings)

        list_predictions_dict.append(
            {
                "user_id": np.concatenate(
                    [
                        [user] * len(candidate)
                        for user, candidate in zip(batch_users, candidates)
                    ]
                ),
                "item_id": candidates.numpy().flatten(),
                "score": scores.numpy().flatten(),
            }
        )

    # Combine all batches
    df_predictions = pd.concat(
        [
            pd.DataFrame(batch_predictions)
            for batch_predictions in list_predictions_dict
        ],
        ignore_index=True,
    ).astype({"item_id": str})  # convert bytes to string

    # Return filtered out items that users have already interacted with in training data by performing an anti-join
    return filter_predictions(df_predictions, train_data)


def compute_metrics(
    test_data: pd.DataFrame,
    df_predictions: pd.DataFrame,
    train_data: pd.DataFrame,
    k: int,
    prefix: Optional[str] = "",
) -> Dict[str, float]:
    """
    Computes evaluation metrics at top-k: precision, recall, coverage, and novelty.

    Args:
        test_data (pd.DataFrame): Ground truth user-item interactions (columns: 'user_id', 'item_id').
        df_predictions (pd.DataFrame): Predicted scores for user-item pairs
                                       (columns: 'user_id', 'item_id', 'score').
        train_data (pd.DataFrame): Historical train interactions (columns: 'user_id', 'item_id').
        k (int): Cutoff for top-k retrieval.
        prefix (str, optional): Prefix for metric keys in output dictionary. Defaults to "".

    Returns:
        Dict[str, float]: Dictionary containing:
            - {prefix}precision_at_k
            - {prefix}recall_at_k
            - {prefix}coverage_at_k
            - {prefix}novelty_at_k
    """

    # Column definitions
    col_user = "user_id"
    col_item = "item_id"
    col_prediction = "score"

    # Calculate metrics
    precision = precision_at_k(
        test_data,
        df_predictions,
        col_user=col_user,
        col_item=col_item,
        col_prediction=col_prediction,
        relevancy_method="top_k",
        k=k,
    )

    recall = recall_at_k(
        test_data,
        df_predictions,
        col_user=col_user,
        col_item=col_item,
        col_prediction=col_prediction,
        relevancy_method="top_k",
        k=k,
    )

    # Filter df_predictions to keep top k recommendations because original catalog_coverage and novelty  do not support filtering by k
    df_predictions_diversity_metrics = (
        df_predictions.groupby("user_id")
        .apply(lambda x: x.head(k))
        .reset_index(drop=True)
    )
    coverage = catalog_coverage(
        train_data,
        df_predictions_diversity_metrics,
        col_user=col_user,
        col_item=col_item,
    )
    novelty_metric = novelty(
        train_data,
        df_predictions_diversity_metrics,
        col_user=col_user,
        col_item=col_item,
    )

    ## Assemble metrics in dict
    metrics = {
        f"{prefix}precision_at_{k}": precision,
        f"{prefix}recall_at_{k}": recall,
        f"{prefix}novelty_at_{k}": novelty_metric,
        f"{prefix}coverage_at_{k}": coverage,
    }
    return metrics


def core_buckets(
    train_data: pd.DataFrame, test_data: pd.DataFrame
) -> Tuple[pd.Series, pd.Series]:
    """Core-number bucket (core_1, core_2_4, ..., unseen) of each test user and item,
    from the k-core decomposition of the training clicks (utils/k_core.py)."""
    user_core, item_core = core_numbers(distinct_pairs(train_data))
    test_users = pd.unique(test_data["user_id"])
    test_items = pd.unique(test_data["item_id"])
    return (
        core_bucket(user_core.reindex(test_users)),
        core_bucket(item_core.reindex(test_items)),
    )


def compute_core_bucket_recalls(
    test_data: pd.DataFrame,
    df_predictions: pd.DataFrame,
    user_buckets: Optional[pd.Series],
    item_buckets: Optional[pd.Series],
    k: int,
    prefix: Optional[str] = "",
) -> Dict[str, float]:
    """Recall@k by core-number bucket:
    - {prefix}core_recall_at_{k}_user_{bucket}: users of the bucket only;
    - {prefix}core_recall_at_{k}_item_{bucket}: test items of the bucket only (share of the
      bucket's relevant items found in the top-k), all users.
    A side whose buckets are None is skipped.

    >>> test = pd.DataFrame({"user_id": ["u1", "u1", "u2"], "item_id": ["a", "b", "a"]})
    >>> predictions = pd.DataFrame({"user_id": ["u1", "u2"], "item_id": ["a", "c"],
    ...     "score": [1.0, 1.0]})
    >>> users = pd.Series({"u1": "core_1", "u2": "core_5_9"})
    >>> items = pd.Series({"a": "core_5_9", "b": "unseen"})
    >>> metrics = compute_core_bucket_recalls(test, predictions, users, items, k=1)
    >>> {name: round(value, 2) for name, value in sorted(metrics.items())}
    {'core_recall_at_1_item_core_5_9': 0.5, 'core_recall_at_1_item_unseen': 0.0, 'core_recall_at_1_user_core_1': 0.5, 'core_recall_at_1_user_core_5_9': 0.0}
    """
    metrics = {}
    for side, column, buckets in (
        ("user", "user_id", user_buckets),
        ("item", "item_id", item_buckets),
    ):
        if buckets is None:
            continue
        test_bucket = test_data[column].map(buckets)
        for bucket in sorted(test_bucket.dropna().unique()):
            test_subset = test_data[test_bucket == bucket]
            predictions_subset = (
                df_predictions[df_predictions["user_id"].isin(test_subset["user_id"])]
                if side == "user"
                else df_predictions
            )
            metrics[f"{prefix}core_recall_at_{k}_{side}_{bucket}"] = float(
                recall_at_k(
                    test_subset,
                    predictions_subset,
                    col_user="user_id",
                    col_item="item_id",
                    col_prediction="score",
                    relevancy_method="top_k",
                    k=k,
                )
            )
    return metrics


def evaluate(
    model: tf.keras.models.Model,
    storage_path: str,
    train_dataset_name: str,
    test_dataset_name: str,
    dummy: bool,
) -> Dict[str, float]:
    """
    Runs the full evaluation pipeline for a retrieval model, including:
    - Data loading
    - Prediction generation
    - Metric computation (precision, recall, novelty, and coverage)

    Optionally compares against random and popularity-based baselines.

    Args:
        model (tf.keras.models.Model): Trained two-tower retrieval model.
        storage_path (str): Path to data storage.
        train_dataset_name (str): Filename of train dataset in storage.
        test_dataset_name (str): Filename of test dataset in storage.
        dummy (bool): Whether to also compute metrics for random and popularity baselines.
    Returns:
        Dict[str, float]: Dictionary containing evaluation metrics for each k value.
    """

    logger.info("Getting data for evaluation")
    data_dict = load_data_for_evaluation(
        storage_path=storage_path,
        train_dataset_name=train_dataset_name,
        test_dataset_name=test_dataset_name,
    )

    # Two fixed samples of test users (same users on every run on the same data):
    # - global: EVALUATION_USER_NUMBER users, for the global metrics;
    # - stratified: up to STRATIFIED_USERS_PER_BUCKET users per user core bucket, for
    #   the recall by user bucket (a random sample leaves the rare buckets with few users).
    user_buckets, item_buckets = core_buckets(data_dict["train"], data_dict["test"])
    global_users = sample_users(data_dict["test"], EVALUATION_USER_NUMBER)
    bucket_users = stratified_users(user_buckets, STRATIFIED_USERS_PER_BUCKET)
    users_to_predict = pd.unique(np.concatenate([global_users, bucket_users]))
    logger.info(
        f"Predicting for {len(users_to_predict)} users: {len(global_users)} global, "
        f"{len(bucket_users)} stratified by core bucket"
    )

    logger.info("Inferring model predictions")
    df_predictions = generate_predictions(
        model=model,
        train_data=data_dict["train"],
        test_data=data_dict["test"],
        max_k=max(LIST_K),
        users_to_test=users_to_predict,
    )
    list_predictions_to_evaluate = [{"predictions": df_predictions, "prefix": ""}]

    if dummy:
        # Same users as the model
        predicted_users = users_to_predict.tolist()
        logger.info(f"Using {len(predicted_users)} users for baseline evaluations")

        logger.info("Generating SVD baseline predictions")
        list_predictions_to_evaluate.append(
            {
                "predictions": generate_svd_baseline(
                    test_data=data_dict["test"],
                    train_data=data_dict["train"],
                    num_recommendations=max(LIST_K),
                    specific_users=predicted_users,
                ),
                "prefix": "svd_",
            }
        )

        logger.info("Generating random baseline predictions")
        list_predictions_to_evaluate.append(
            {
                "predictions": generate_random_baseline(
                    test_data=data_dict["test"],
                    train_data=data_dict["train"],
                    num_recommendations=max(LIST_K),
                    specific_users=predicted_users,
                ),
                "prefix": "random_",
            }
        )

        logger.info("Generating popularity baseline predictions")
        list_predictions_to_evaluate.append(
            {
                "predictions": generate_popularity_baseline(
                    test_data=data_dict["test"],
                    train_data=data_dict["train"],
                    num_recommendations=max(LIST_K),
                    specific_users=predicted_users,
                ),
                "prefix": "popular_",
            }
        )

    def on_users(data: pd.DataFrame, users: np.ndarray) -> pd.DataFrame:
        return data[data["user_id"].isin(users)]

    global_test = on_users(data_dict["test"], global_users)
    bucket_test = on_users(data_dict["test"], bucket_users)

    logger.info("Computing metrics on the global sample")
    metrics = {}
    for predictions in list_predictions_to_evaluate:
        for k in LIST_K:
            metrics.update(
                compute_metrics(
                    test_data=global_test,
                    df_predictions=on_users(predictions["predictions"], global_users),
                    train_data=data_dict["train"],
                    k=k,
                    prefix=predictions["prefix"],
                )
            )

    logger.info("Computing recall by core-number bucket")
    # Users: stratified sample; items: global sample (stratified by user, not item)
    for bucket, count in user_buckets[bucket_users].value_counts().items():
        metrics[f"n_test_users_{bucket}"] = int(count)
    global_items = item_buckets[pd.unique(global_test["item_id"])]
    for bucket, count in global_items.value_counts().items():
        metrics[f"n_test_items_{bucket}"] = int(count)
    for predictions in list_predictions_to_evaluate:
        for k in LIST_K:
            metrics.update(
                compute_core_bucket_recalls(
                    test_data=bucket_test,
                    df_predictions=on_users(predictions["predictions"], bucket_users),
                    user_buckets=user_buckets,
                    item_buckets=None,
                    k=k,
                    prefix=predictions["prefix"],
                )
            )
            metrics.update(
                compute_core_bucket_recalls(
                    test_data=global_test,
                    df_predictions=on_users(predictions["predictions"], global_users),
                    user_buckets=None,
                    item_buckets=item_buckets,
                    k=k,
                    prefix=predictions["prefix"],
                )
            )

    return metrics
