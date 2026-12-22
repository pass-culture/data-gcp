"""Evaluate the ML linkage against the identifier (EAN/ISBN) links of the same run.

The identifier links are an independent reference: an offer whose EAN is the EAN of
a backend product should be linked to that product. Comparing them with the ML
output gives a recall and a precision for the product workflow, the cause of each
miss, and a pair recall for the offer clustering.
"""

import pandas as pd

from src.matching.record_linkage import setup_matching

CANDIDATE_COL = "item_id_candidate"
REFERENCE_COL = "item_id_reference"
PRODUCT_PREFIX = "product-"

# Outcome of a reference pair (offer, product), checked in this order.
OUTCOMES = [
    "hit",  # ML linked the same product
    "not_in_sources",  # the product is not among the ML sources
    "not_retrieved",  # the vector search did not return the product
    "edition_conflict",  # both editions are known and differ
    "below_threshold",  # Jaro-Winkler on oeuvre below the matching threshold
    "other_product",  # ML linked another product
    "unexplained",  # retrieved, above threshold, but no ML link
]


def _rate(numerator: float, denominator: float) -> float:
    """Share between 0 and 1; 0 when the denominator is 0."""
    return float(numerator) / float(denominator) if denominator else 0.0


def build_product_reference(
    identifier_links: pd.DataFrame, link_method: str
) -> pd.DataFrame:
    """
    Reference pairs (offer, product) for one identifier link method.

    Args:
        identifier_links (pd.DataFrame): `linked_identifier` rows, with `offer_id`,
            `item_id` and `link_method`.
        link_method (str): `identifier_field` or `identifier_description`.

    Returns:
        pd.DataFrame: `item_id_candidate` (`offer-<offer_id>`) and
        `item_id_reference` (`product-<product_id>`), one row per offer.
    """
    links = identifier_links[
        (identifier_links["link_method"] == link_method)
        & identifier_links["item_id"].str.startswith(PRODUCT_PREFIX)
    ]
    return pd.DataFrame(
        {
            CANDIDATE_COL: "offer-" + links["offer_id"].astype(str),
            REFERENCE_COL: links["item_id"],
        }
    ).drop_duplicates(CANDIDATE_COL)


def _oeuvre_scores(
    pairs: pd.DataFrame, candidates: pd.DataFrame, sources: pd.DataFrame
) -> pd.Series:
    """Jaro-Winkler score on `oeuvre`, computed as in the product matching."""
    if pairs.empty:
        return pd.Series(dtype=float, index=pairs.index)
    left = candidates.set_index("item_id")[["oeuvre"]]
    right = sources.set_index("item_id")[["oeuvre"]]
    index = pd.MultiIndex.from_arrays([pairs[CANDIDATE_COL], pairs[REFERENCE_COL]])
    features = setup_matching("product").compute(index, left, right)
    return pd.Series(features["oeuvre"].to_numpy(), index=pairs.index)


def classify_product_reference(
    reference: pd.DataFrame,
    candidates: pd.DataFrame,
    sources: pd.DataFrame,
    retrieved_pairs: pd.DataFrame,
    ml_links: pd.DataFrame,
    threshold: float,
) -> pd.DataFrame:
    """
    Outcome of every reference pair whose offer was a product-workflow candidate.

    Args:
        reference (pd.DataFrame): Output of `build_product_reference`.
        candidates (pd.DataFrame): Product-workflow candidates: `item_id`,
            `offer_subcategory_id`, `offer_name`, `oeuvre`, `edition`.
        sources (pd.DataFrame): Product-workflow sources: `item_id`, `offer_name`,
            `oeuvre`, `edition`.
        retrieved_pairs (pd.DataFrame): Vector-search output:
            `item_id_candidate`, `item_id_synchro`.
        ml_links (pd.DataFrame): Product-workflow links: `item_id_candidate`,
            `item_id_synchro`.
        threshold (float): Jaro-Winkler threshold of the product matching.

    Returns:
        pd.DataFrame: One row per reference pair in scope, with the offer and
        product names, the ML product (if any), `oeuvre_score` and `outcome`.
    """
    candidate_info = candidates.drop_duplicates("item_id").rename(
        columns={
            "item_id": CANDIDATE_COL,
            "offer_name": "offer_name_candidate",
            "oeuvre": "oeuvre_candidate",
            "edition": "edition_candidate",
        }
    )[
        [
            CANDIDATE_COL,
            "offer_subcategory_id",
            "offer_name_candidate",
            "oeuvre_candidate",
            "edition_candidate",
        ]
    ]
    source_info = sources.drop_duplicates("item_id").rename(
        columns={
            "item_id": REFERENCE_COL,
            "offer_name": "offer_name_reference",
            "edition": "edition_reference",
        }
    )[[REFERENCE_COL, "offer_name_reference", "edition_reference"]]

    pairs = reference.merge(candidate_info, on=CANDIDATE_COL, how="inner")
    pairs = pairs.merge(source_info, on=REFERENCE_COL, how="left", indicator=True)
    pairs["in_sources"] = pairs.pop("_merge") == "both"

    retrieved = set(
        zip(
            retrieved_pairs[CANDIDATE_COL],
            retrieved_pairs["item_id_synchro"],
            strict=False,
        )
    )
    pairs["retrieved"] = [
        (c, r) in retrieved
        for c, r in zip(pairs[CANDIDATE_COL], pairs[REFERENCE_COL], strict=False)
    ]

    ml_products = ml_links.groupby(CANDIDATE_COL)["item_id_synchro"].agg(set)
    pairs["ml_products"] = pairs[CANDIDATE_COL].map(ml_products)
    pairs["is_hit"] = [
        isinstance(products, set) and reference_id in products
        for products, reference_id in zip(
            pairs["ml_products"], pairs[REFERENCE_COL], strict=False
        )
    ]
    pairs["has_ml_link"] = pairs["ml_products"].apply(lambda p: isinstance(p, set))
    pairs["item_id_ml"] = pairs["ml_products"].apply(
        lambda p: ", ".join(sorted(p)) if isinstance(p, set) else None
    )

    in_reach = pairs["in_sources"] & pairs["retrieved"]
    pairs["oeuvre_score"] = float("nan")
    pairs.loc[in_reach, "oeuvre_score"] = _oeuvre_scores(
        pairs[in_reach], candidates, sources
    )
    both_editions = (
        pairs["edition_candidate"].notna() & pairs["edition_reference"].notna()
    )
    edition_conflict = both_editions & (
        pairs["edition_candidate"].astype(object)
        != pairs["edition_reference"].astype(object)
    )

    conditions = [
        pairs["is_hit"],
        ~pairs["in_sources"],
        ~pairs["retrieved"],
        edition_conflict,
        pairs["oeuvre_score"] < threshold,
        pairs["has_ml_link"],
    ]
    pairs["outcome"] = "unexplained"
    for outcome, condition in reversed(list(zip(OUTCOMES, conditions, strict=False))):
        pairs.loc[condition, "outcome"] = outcome
    return pairs.drop(columns=["ml_products", "in_sources", "retrieved", "is_hit"])


def product_reference_metrics(
    classified: pd.DataFrame, reference: pd.DataFrame, prefix: str
) -> dict[str, float]:
    """
    Recall, precision and outcome shares of the product workflow.

    Args:
        classified (pd.DataFrame): Output of `classify_product_reference`.
        reference (pd.DataFrame): The full reference, to count the offers that
            were not product-workflow candidates.
        prefix (str): Metric name prefix, e.g. `ref_field_product`.

    Returns:
        dict[str, float]: `<prefix>_pairs_count`, `<prefix>_out_of_scope_count`,
        `<prefix>_recall`, `<prefix>_precision` and `<prefix>_<outcome>_rate`.
    """
    in_scope = len(classified)
    hits = int((classified["outcome"] == "hit").sum())
    with_ml_link = int(classified["has_ml_link"].sum())
    metrics = {
        f"{prefix}_pairs_count": in_scope,
        f"{prefix}_out_of_scope_count": len(reference) - in_scope,
        f"{prefix}_recall": _rate(hits, in_scope),
        f"{prefix}_precision": _rate(hits, with_ml_link),
    }
    counts = classified["outcome"].value_counts()
    for outcome in OUTCOMES:
        metrics[f"{prefix}_{outcome}_rate"] = _rate(counts.get(outcome, 0), in_scope)
    return metrics


def product_reference_by_subcategory(classified: pd.DataFrame) -> pd.DataFrame:
    """Outcome counts, recall and precision per offer subcategory."""
    if classified.empty:
        return pd.DataFrame(columns=["offer_subcategory_id", "pairs_count", *OUTCOMES])
    table = (
        pd.crosstab(classified["offer_subcategory_id"], classified["outcome"])
        .reindex(columns=OUTCOMES, fill_value=0)
        .reset_index()
    )
    table["pairs_count"] = table[OUTCOMES].sum(axis=1)
    with_ml_link = classified.groupby("offer_subcategory_id")["has_ml_link"].sum()
    table["recall"] = table["hit"] / table["pairs_count"]
    table["precision"] = (
        table["hit"] / table["offer_subcategory_id"].map(with_ml_link)
    ).fillna(0.0)
    return table


def disagreement_sample(classified: pd.DataFrame, size: int = 200) -> pd.DataFrame:
    """
    A deterministic sample of the pairs to review: ML linked another product, or
    the names are below the matching threshold.
    """
    rows = classified[classified["outcome"].isin(["other_product", "below_threshold"])]
    order = pd.util.hash_pandas_object(rows[CANDIDATE_COL], index=False)
    return (
        rows.assign(_order=order.to_numpy())
        .sort_values("_order")
        .head(size)[
            [
                CANDIDATE_COL,
                "offer_subcategory_id",
                "outcome",
                "offer_name_candidate",
                REFERENCE_COL,
                "offer_name_reference",
                "item_id_ml",
                "oeuvre_score",
            ]
        ]
    )


def cluster_reference_metrics(
    identifier_links: pd.DataFrame,
    offer_candidates: pd.DataFrame,
    clusters: pd.DataFrame,
) -> dict[str, float]:
    """
    Pair recall of the offer clustering against identifier groups.

    Two offer-workflow candidates with the same identifier should be in the same
    ML cluster. Pairs are counted per group, without being built.

    Args:
        identifier_links (pd.DataFrame): `linked_identifier` rows, with `offer_id`
            and `identifier`.
        offer_candidates (pd.DataFrame): Offer-workflow candidates, with `item_id`.
        clusters (pd.DataFrame): Offer-workflow output, with `item_id_candidate`
            and `new_item_id`.

    Returns:
        dict[str, float]: `ref_cluster_pairs_count`, `ref_cluster_pair_recall`,
        `ref_cluster_evaluated_clusters_count` and `ref_cluster_mixed_ean_rate`
        (ML clusters whose offers with an identifier carry several identifiers).
    """
    offers = pd.DataFrame(
        {
            CANDIDATE_COL: "offer-" + identifier_links["offer_id"].astype(str),
            "identifier": identifier_links["identifier"],
        }
    )
    offers = offers[offers[CANDIDATE_COL].isin(offer_candidates["item_id"])]
    cluster_of = clusters.drop_duplicates(CANDIDATE_COL).set_index(CANDIDATE_COL)[
        "new_item_id"
    ]
    # Offers outside any ML cluster are their own item.
    offers["cluster"] = (
        offers[CANDIDATE_COL].map(cluster_of).fillna(offers[CANDIDATE_COL])
    )

    def pair_count(sizes: pd.Series) -> int:
        return int((sizes * (sizes - 1) // 2).sum())

    reference_pairs = pair_count(offers.groupby("identifier").size())
    recovered_pairs = pair_count(offers.groupby(["identifier", "cluster"]).size())

    clustered = offers[offers[CANDIDATE_COL].isin(cluster_of.index)]
    identifiers_per_cluster = clustered.groupby("cluster")["identifier"].nunique()
    evaluated_clusters = clustered.groupby("cluster").size()
    evaluated_clusters = evaluated_clusters[evaluated_clusters > 1].index
    mixed = int((identifiers_per_cluster.loc[evaluated_clusters] > 1).sum())
    return {
        "ref_cluster_pairs_count": reference_pairs,
        "ref_cluster_pair_recall": _rate(recovered_pairs, reference_pairs),
        "ref_cluster_evaluated_clusters_count": len(evaluated_clusters),
        "ref_cluster_mixed_ean_rate": _rate(mixed, len(evaluated_clusters)),
    }


def evaluate_against_identifiers(
    identifier_links: pd.DataFrame,
    product_candidates: pd.DataFrame,
    product_sources: pd.DataFrame,
    product_retrieved: pd.DataFrame,
    product_links: pd.DataFrame,
    offer_candidates: pd.DataFrame,
    offer_clusters: pd.DataFrame,
    threshold: float,
) -> tuple[dict[str, float], dict[str, pd.DataFrame]]:
    """
    Every metric and table of the evaluation against the identifier links.

    Args:
        identifier_links (pd.DataFrame): `linked_identifier` rows.
        product_candidates (pd.DataFrame): Product-workflow candidates.
        product_sources (pd.DataFrame): Product-workflow sources.
        product_retrieved (pd.DataFrame): Product vector-search pairs.
        product_links (pd.DataFrame): Product-workflow links.
        offer_candidates (pd.DataFrame): Offer-workflow candidates.
        offer_clusters (pd.DataFrame): Offer-workflow links with cluster ids.
        threshold (float): Jaro-Winkler threshold of the product matching.

    Returns:
        tuple: The metrics (`ref_evaluated` = 0 and nothing else when there is no
        identifier link), and the tables to save, by file name.
    """
    if identifier_links.empty:
        return {"ref_evaluated": 0}, {}

    metrics: dict[str, float] = {"ref_evaluated": 1}
    tables: dict[str, pd.DataFrame] = {}
    for source in ("field", "description"):
        reference = build_product_reference(identifier_links, f"identifier_{source}")
        classified = classify_product_reference(
            reference,
            product_candidates,
            product_sources,
            product_retrieved,
            product_links,
            threshold,
        )
        metrics.update(
            product_reference_metrics(classified, reference, f"ref_{source}_product")
        )
        tables[f"product_{source}_by_subcategory.csv"] = (
            product_reference_by_subcategory(classified)
        )
        tables[f"product_{source}_disagreements_sample.csv"] = disagreement_sample(
            classified
        )

    metrics.update(
        cluster_reference_metrics(identifier_links, offer_candidates, offer_clusters)
    )
    return metrics, tables
