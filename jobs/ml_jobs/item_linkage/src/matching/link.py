import multiprocessing as mp
from typing import List, Tuple

import pandas as pd
import recordlinkage
from loguru import logger

from src.config import MatchingFeature


def setup_matching(features: dict[str, MatchingFeature]) -> recordlinkage.Compare:
    """
    Setup the record linkage comparison model.

    Args:
        features (dict[str, MatchingFeature]): matching.features of the workflow config.

    Returns:
        recordlinkage.Compare: Configured comparison model.
    """
    comparator = recordlinkage.Compare()
    for feature_name, comparison_params in features.items():
        if comparison_params.method == "exact":
            comparator.exact(
                feature_name,
                feature_name,
                missing_value=comparison_params.missing_value,
                label=feature_name,
            )
        else:
            comparator.string(
                feature_name,
                feature_name,
                method=comparison_params.method,
                threshold=None,
                missing_value=comparison_params.missing_value,
                label=feature_name,
            )

    return comparator


def get_links(
    candidate_links: pd.MultiIndex,
    comparator: recordlinkage.Compare,
    thresholds: dict[str, float],
    matches_required: int,
    table_left: pd.DataFrame,
    table_right: pd.DataFrame,
) -> pd.DataFrame:
    """
    Get links between candidate pairs based on the comparison model.
    Candidate_links are the pairs of indices to compare, from table_left and table_right.
    Then we check the matches for each comparison feature.
    If two entries have the required number of matches then they are linked.
    Args:
        candidate_links (pd.MultiIndex): Candidate links.
        comparator (recordlinkage.Compare): Comparison model.
        thresholds (dict[str, float]): Score a feature must reach to count as a match.
        matches_required (int): Number of features that must match.
        table_left (pd.DataFrame): Left table for comparison.
        table_right (pd.DataFrame): Right table for comparison.

    Returns:
        pd.DataFrame: Dataframe containing matched pairs.
    """

    def threshold(value, thr):
        if value < thr:
            return 0
        else:
            return 1

    features = comparator.compute(candidate_links, table_left, table_right)
    features_w_threshold = features.assign(
        **{
            name: features[name].apply(threshold, thr=thr)
            for name, thr in thresholds.items()
        }
    )
    matches = features[
        features_w_threshold.sum(axis=1) >= matches_required
    ].reset_index()
    return matches.rename(
        columns={
            "level_0": "index_1",
            "level_1": "index_2",
            **{name: f"{name}_score" for name in thresholds},
        }
    )


def _chunkify(lst: List, n: int) -> List[List]:
    """
    Split a list into n approximately equal chunks.

    Args:
        lst (List): List to be split.
        n (int): Number of chunks.

    Returns:
        List[List]: List of n chunks.
    """
    return [lst[i::n] for i in range(n)]


def multiprocess_matching(
    candidate_links: pd.MultiIndex,
    cpr_cl: recordlinkage.Compare,
    thresholds: dict[str, float],
    matches_required: int,
    table_left: pd.DataFrame,
    table_right: pd.DataFrame,
) -> pd.DataFrame:
    """
    Perform record linkage using multiple processes.

    Args:
        candidate_links (pd.MultiIndex): Candidate links.
        cpr_cl (recordlinkage.Compare): Comparison model.
        thresholds (dict[str, float]): Score a feature must reach to count as a match.
        matches_required (int): Number of features that must match.
        table_left (pd.DataFrame): Left table for comparison.
        table_right (pd.DataFrame): Right table for comparison.

    Returns:
        pd.DataFrame: Dataframe containing matched pairs.
    """
    n_processors = mp.cpu_count()
    chunks = _chunkify(candidate_links, n_processors)
    args = [
        (chunk, cpr_cl, thresholds, matches_required, table_left, table_right)
        for chunk in chunks
    ]
    with mp.Pool(processes=n_processors) as pool:
        results = pool.starmap(get_links, args)
    return pd.concat(results)


def prepare_links_and_extract_ids(
    indexer: recordlinkage.Index,
    linkage_candidates: pd.DataFrame,
) -> Tuple[pd.MultiIndex, pd.DataFrame, pd.DataFrame]:
    """
    Prepare tables for record linkage.

    Args:
        indexer (recordlinkage.Index): Indexer for candidate generation.
        linkage_candidates (pd.DataFrame): Dataframe containing linkage candidates.
        catalog (pd.DataFrame): Catalog dataframe with item details.

    Returns:
        Tuple[pd.MultiIndex, pd.DataFrame, pd.DataFrame]: Candidate links, cleaned left and right tables.
    """

    candidates_linked_ids = (
        linkage_candidates[["item_id_candidate", "candidates_id"]]
        .drop_duplicates()
        .reset_index(drop=True)
        .rename(columns={"item_id_candidate": "item_id"})
    )
    sources_retrived_ids = (
        linkage_candidates[["item_id_synchro", "candidates_id", "_distance"]]
        .drop_duplicates()
        .reset_index(drop=True)
        .rename(columns={"item_id_synchro": "item_id"})
    )
    links_candidate_source = indexer.index(candidates_linked_ids, sources_retrived_ids)

    return links_candidate_source, candidates_linked_ids, sources_retrived_ids


def postprocess_matching(matches, item_singletons_clean, sources_clean, rank_by):
    """
    Postprocess the matching results.

    Args:
        matches (pd.DataFrame): Matched pairs dataframe.
        item_singletons_clean (pd.DataFrame): Cleaned singletons dataframe.
        sources_clean (pd.DataFrame): Cleaned synchro dataframe.
        rank_by (str): Feature whose score keeps the best match of each candidate.

    Returns:
        pd.DataFrame: Final linkage dataframe.
    """

    item_singletons_clean = (
        item_singletons_clean.reset_index()
        .rename(columns={"index": "index_1"})
        .astype({"index_1": str})
    )

    sources_clean = (
        sources_clean.reset_index()
        .rename(columns={"index": "index_2"})
        .astype({"index_2": str})
    )

    matches[["index_1", "index_2"]] = matches[["index_1", "index_2"]].astype(str)

    linkage_raw = (
        matches.merge(sources_clean, on="index_2", how="left")
        .merge(
            item_singletons_clean,
            on="index_1",
            how="left",
            suffixes=("_synchro", "_candidate"),
        )
        .drop(columns=["index_1", "index_2"])
    )

    # Second guard for different editions in matches: veto any pair whose editions are both present and different.
    # This could happend for very few items beacuse of indexing errors.
    both_editions_present = (
        linkage_raw["edition_synchro"].notna()
        & linkage_raw["edition_candidate"].notna()
    )
    edition_conflict = both_editions_present & (
        linkage_raw["edition_synchro"] != linkage_raw["edition_candidate"]
    )
    logger.info(
        f"Dropping {int(edition_conflict.sum())} pairs with conflicting editions"
    )
    linkage_raw = linkage_raw[~edition_conflict]

    score = f"{rank_by}_score"
    max_scores = linkage_raw.groupby("item_id_candidate")[score].transform("max")
    logger.info(f"linkage_raw columns: {linkage_raw.columns}")
    linkage_clean = linkage_raw[linkage_raw[score] == max_scores]
    logger.info(f"linkage_clean columns: {linkage_clean.columns}")
    num_duplicate_matches = (
        linkage_clean["item_id_candidate"].value_counts().gt(1).sum()
    )
    linkage_final = linkage_clean.drop_duplicates(
        subset=["item_id_synchro", "item_id_candidate"]
    )
    logger.info(f"linkage_final columns: {linkage_final.columns}")
    return linkage_final, num_duplicate_matches


def extract_unmatched_elements(
    candidates: pd.DataFrame, output: pd.DataFrame
) -> pd.DataFrame:
    """
    Extract unmatched elements from the candidates.

    Args:
        candidates (pd.DataFrame): Candidates dataframe.
        output (pd.DataFrame): Output dataframe.

    Returns:
        pd.DataFrame: Unmatched elements dataframe.
    """
    item_id_candidates = output[["item_id_candidate"]].drop_duplicates()
    merged_df = (
        candidates[["item_id"]]
        .merge(
            item_id_candidates,
            left_on="item_id",
            right_on="item_id_candidate",
            how="left",
            indicator=True,
        )
        .drop(columns=["item_id_candidate"])
    )
    unmatched_elements = merged_df[merged_df["_merge"] == "left_only"].drop(
        columns=["_merge"]
    )
    return unmatched_elements
