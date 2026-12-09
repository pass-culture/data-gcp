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
    USER_BATCH_SIZE,
)
from commons.data_collect_queries import read_from_gcs
from two_towers_model.utils.baseline_prediction import (
    filter_predictions,
    generate_popularity_baseline,
    generate_random_baseline,
    generate_svd_baseline,
)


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
    train_data = read_from_gcs(
        storage_path, train_dataset_name, parallel=False, columns=list_columns_to_keep
    ).drop_duplicates()
    logger.info(
        f"Number of unique (user, item) interactions in train data: {train_data.shape[0]}"
    )

    logger.info("Load test data")
    test_data = (
        read_from_gcs(
            storage_path,
            test_dataset_name,
            parallel=False,
            columns=list_columns_to_keep,
        )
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


def get_users_to_test(test_data: pd.DataFrame) -> Tuple[pd.DataFrame, np.ndarray]:
    """
    Get users to test and filter test data based on all_users flag.

    Args:
        test_data (pd.DataFrame): DataFrame containing test data with 'user_id' column.

    Returns:
        Tuple[pd.DataFrame, numpy array]: Tuple containing the filtered test data and the list of users to test.
    """
    users_to_test = test_data["user_id"].unique()
    total_n_users = len(users_to_test)
    if not ALL_USERS:
        users_to_test = users_to_test[: min(EVALUATION_USER_NUMBER, total_n_users)]
        test_data = test_data[test_data.user_id.isin(users_to_test)]
        logger.info(f"Computing metrics for {len(users_to_test)} users")
    else:
        logger.info(f"Computing metrics for all users ({total_n_users}) users)")
    return test_data, users_to_test


def generate_predictions(
    model,
    train_data: pd.DataFrame,
    test_data: pd.DataFrame,
    max_k: int,
) -> pd.DataFrame:
    """
    Generates item recommendations for each user in the test dataset using a brute-force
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

    # Truncate test data if not all users are to be evaluated
    test_data, users_to_test = get_users_to_test(test_data)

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

    logger.info("Inferring model predictions")
    df_predictions = generate_predictions(
        model=model,
        train_data=data_dict["train"],
        test_data=data_dict["test"],
        max_k=max(LIST_K),
    )
    list_predictions_to_evaluate = [{"predictions": df_predictions, "prefix": ""}]

    if dummy:
        # Extract unique users from model predictions to ensure consistent user set
        predicted_users = df_predictions["user_id"].unique().tolist()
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

    logger.info("Computing metrics")
    metrics = {}
    for predictions in list_predictions_to_evaluate:
        for k in LIST_K:
            metrics.update(
                compute_metrics(
                    test_data=data_dict["test"],
                    df_predictions=predictions["predictions"],
                    train_data=data_dict["train"],
                    k=k,
                    prefix=predictions["prefix"],
                )
            )

    return metrics


# ----------------------------------------------------------------------------------------
# Evaluation at a cutoff T (evaluate.py --cutoff-eval)
# ----------------------------------------------------------------------------------------

# Storage names of the embeddings written by train.py (--eval-*-table-name): test users
# and candidate items (bookable at T), embedded with their features at T.
EVAL_EMBEDDINGS = {"user": "eval_user_embeddings", "item": "eval_item_embeddings"}


def eval_embeddings_table(tower: str, run_tag: Optional[str] = None) -> str:
    """Storage name of a tower's evaluation embeddings. With a run tag (several runs
    sharing the same STORAGE_PATH, e.g. a fan-out of configs), each run has its own
    folder.

    >>> eval_embeddings_table("user")
    'eval_user_embeddings'
    >>> eval_embeddings_table("item", "at-date-id8")
    'runs/at-date-id8/eval_item_embeddings'
    """
    name = EVAL_EMBEDDINGS[tower]
    return f"runs/{run_tag}/{name}" if run_tag else name


def top_k_predictions(
    user_embeddings: pd.DataFrame,
    item_embeddings: pd.DataFrame,
    users: np.ndarray,
    k: int,
    batch_size: int = USER_BATCH_SIZE,
) -> pd.DataFrame:
    """Top-k candidate items of each user by dot product (brute force).

    Embeddings: DataFrames with `user_id` / `item_id` and `embedding` (arrays).
    Returns the columns user_id, item_id, score, k rows per user (fewer if there are
    fewer candidates).
    """
    item_ids = item_embeddings["item_id"].astype(str).to_numpy()
    index = tfrs.layers.factorized_top_k.BruteForce(k=min(k, len(item_ids)))
    index.index(
        candidates=tf.constant(np.stack(item_embeddings["embedding"].to_numpy())),
        identifiers=tf.constant(item_ids),
    )
    vectors = user_embeddings.set_index("user_id")["embedding"]
    batches = []
    for start in range(0, len(users), batch_size):
        batch_users = users[start : start + batch_size]
        scores, candidates = index(
            tf.constant(np.stack(vectors.loc[batch_users].to_numpy()))
        )
        batches.append(
            pd.DataFrame(
                {
                    "user_id": np.repeat(batch_users, candidates.shape[1]),
                    "item_id": candidates.numpy().astype(str).ravel(),
                    "score": scores.numpy().ravel(),
                }
            )
        )
    return pd.concat(batches, ignore_index=True)


def popularity_before_cutoff(
    train_data: pd.DataFrame, candidates: np.ndarray, users: np.ndarray, k: int
) -> pd.DataFrame:
    """Baseline: the same top-k candidates for every user, ranked by their number of
    training clicks (before T). Candidates never clicked come last.

    >>> train = pd.DataFrame({"user_id": ["u", "v", "v"], "item_id": ["b", "b", "c"]})
    >>> candidates, users = np.array(["a", "b", "c"]), np.array(["w"])
    >>> popularity_before_cutoff(train, candidates, users, 2).item_id.tolist()
    ['b', 'c']
    """
    counts = (
        train_data["item_id"].value_counts().reindex(candidates, fill_value=0)
    ).sort_values(ascending=False, kind="stable")
    top = counts.head(k)
    return pd.DataFrame(
        {
            "user_id": np.repeat(users, len(top)),
            "item_id": np.tile(top.index.to_numpy(), len(users)),
            "score": np.tile(top.to_numpy().astype(float), len(users)),
        }
    )


def random_candidates(
    candidates: np.ndarray, users: np.ndarray, k: int, seed: int = 0
) -> pd.DataFrame:
    """Baseline: k random candidates per user."""
    rng = np.random.default_rng(seed)
    k = min(k, len(candidates))
    picks = np.concatenate(
        [rng.choice(candidates, size=k, replace=False) for _ in users]
    )
    return pd.DataFrame(
        {
            "user_id": np.repeat(users, k),
            "item_id": picks,
            "score": np.tile(np.arange(k, 0, -1, dtype=float), len(users)),
        }
    )


def cutoff_segments(
    train_data: pd.DataFrame, test_data: pd.DataFrame
) -> Dict[str, Tuple[pd.DataFrame, Optional[np.ndarray]]]:
    """Test subsets reported separately: (test pairs, users to keep in predictions).

    - "": every test pair;
    - warm_user_ / cold_user_: users seen / unseen in the training data (before T);
    - warm_item_ / cold_item_: test pairs whose item was seen / unseen before T
      (recall of the items the model never saw clicked).

    >>> train = pd.DataFrame({"user_id": ["u1"], "item_id": ["a"]})
    >>> test = pd.DataFrame({"user_id": ["u1", "u2", "u2"], "item_id": ["b", "a", "c"]})
    >>> {name: len(pairs) for name, (pairs, _) in cutoff_segments(train, test).items()}
    {'': 3, 'warm_user_': 1, 'cold_user_': 2, 'warm_item_': 1, 'cold_item_': 2}
    """
    seen_users = set(train_data["user_id"])
    seen_items = set(train_data["item_id"])
    warm_user = test_data["user_id"].isin(seen_users)
    warm_item = test_data["item_id"].isin(seen_items)
    return {
        "": (test_data, None),
        "warm_user_": (
            test_data[warm_user],
            test_data.loc[warm_user, "user_id"].unique(),
        ),
        "cold_user_": (
            test_data[~warm_user],
            test_data.loc[~warm_user, "user_id"].unique(),
        ),
        "warm_item_": (test_data[warm_item], None),
        "cold_item_": (test_data[~warm_item], None),
    }


def cutoff_metrics(
    train_data: pd.DataFrame,
    test_data: pd.DataFrame,
    predictions: Dict[str, pd.DataFrame],
    list_k: list,
) -> Dict[str, float]:
    """Precision, recall, coverage and novelty at each k, for every prediction set
    (prefix: "" for the model, e.g. "popular_" for a baseline) and every test segment
    (see cutoff_segments). Items already clicked before T are removed first."""
    metrics = {}
    segments = cutoff_segments(train_data, test_data)
    for model_prefix, df_predictions in predictions.items():
        df_predictions = filter_predictions(df_predictions, train_data)
        for segment_prefix, (segment_test, segment_users) in segments.items():
            if segment_test.empty:
                continue
            segment_predictions = (
                df_predictions
                if segment_users is None
                else df_predictions[df_predictions["user_id"].isin(segment_users)]
            )
            for k in list_k:
                metrics.update(
                    compute_metrics(
                        test_data=segment_test,
                        df_predictions=segment_predictions,
                        train_data=train_data,
                        k=k,
                        prefix=f"{model_prefix}{segment_prefix}",
                    )
                )
    return metrics


def evaluate_at_cutoff(
    storage_path: str,
    train_dataset_name: str,
    test_dataset_name: str,
    dummy: bool,
    run_tag: Optional[str] = None,
) -> Dict[str, float]:
    """Evaluation at a cutoff T: the model was trained on the clicks before T; the test
    clicks (from T on) are ranked among the items bookable at T, with users and items
    embedded from their features at T (train.py --eval-*-table-name). Reports metrics
    overall, for warm / cold users and items, and, with `dummy`, for a popularity
    (clicks before T) and a random baseline over the same candidates."""
    data = load_data_for_evaluation(storage_path, train_dataset_name, test_dataset_name)
    train_data, test_data = data["train"], data["test"]
    user_embeddings = read_from_gcs(
        storage_path, eval_embeddings_table("user", run_tag), parallel=False
    )
    item_embeddings = read_from_gcs(
        storage_path, eval_embeddings_table("item", run_tag), parallel=False
    )
    candidates = item_embeddings["item_id"].astype(str).unique()

    stats = {
        "test_click_share_in_candidates": float(
            test_data["item_id"].isin(candidates).mean()
        ),
        "test_user_count": float(test_data["user_id"].nunique()),
        "candidate_count": float(len(candidates)),
        "cold_user_share": float(
            1
            - test_data["user_id"]
            .drop_duplicates()
            .isin(set(train_data["user_id"]))
            .mean()
        ),
        "cold_item_click_share": float(
            1 - test_data["item_id"].isin(set(train_data["item_id"])).mean()
        ),
    }
    logger.info(f"Cutoff evaluation: {stats}")

    users = test_data["user_id"].unique()
    users = users[np.isin(users, user_embeddings["user_id"].astype(str).to_numpy())]
    if not ALL_USERS and len(users) > EVALUATION_USER_NUMBER:
        users = np.random.default_rng(0).choice(
            users, size=EVALUATION_USER_NUMBER, replace=False
        )
    test_data = test_data[test_data["user_id"].isin(users)]
    logger.info(f"Computing metrics for {len(users)} users")

    # hedge against the filter of items already clicked before T
    k = max(LIST_K) + 100
    predictions = {
        "": top_k_predictions(user_embeddings, item_embeddings, users, k),
    }
    if dummy:
        predictions["popular_"] = popularity_before_cutoff(
            train_data, candidates, users, k
        )
        predictions["random_"] = random_candidates(candidates, users, k)

    return {**stats, **cutoff_metrics(train_data, test_data, predictions, LIST_K)}
