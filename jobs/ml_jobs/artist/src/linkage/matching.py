import uuid

import pandas as pd
from loguru import logger

from src.common.constants import (
    ARTIST_ID_KEY,
    ARTIST_NAME_KEY,
    WIKIDATA_ID_KEY,
)
from src.linkage.constants import (
    ACTION_KEY,
    ARTIST_DESCRIPTION_KEY,
    ARTIST_NAME_SORTED_TO_MATCH_KEY,
    ARTIST_NAME_TO_MATCH_KEY,
    ARTIST_TYPE_KEY,
    ARTIST_WIKI_ID_KEY,
    ARTISTS_KEYS,
    COMMENT_KEY,
    IMG_KEY,
    OFFER_CATEGORY_ID_KEY,
    POSTPROCESSED_ARTIST_NAME_KEY,
    PRODUCT_ID_KEY,
    PRODUCTS_KEYS,
    Action,
    Comment,
)
from src.linkage.preprocessing_utils import (
    add_order_insensitive_name_key,
    build_order_insensitive_name_key,
    extract_artist_name,
    prepare_artist_names_for_matching,
)

CATEGORY_MAPPING = {
    "SPECTACLE": ["music"],
    "MUSIQUE_LIVE": ["music"],
    "MUSIQUE_ENREGISTREE": ["music"],
    "LIVRE": ["book"],
    "CINEMA": ["movie"],
}


ARTIST_IDENTITY_KEYS = [OFFER_CATEGORY_ID_KEY, ARTIST_NAME_SORTED_TO_MATCH_KEY]


def select_canonical_artist_alias(
    preproc_artist_alias_df: pd.DataFrame,
    product_artist_link_df: pd.DataFrame,
    artist_df: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """
    Keep one artist per (offer_category_id, order-insensitive name key).

    An artist is identified by its name and the offer category, whatever its
    role (artist_type) on the products: an author who is also a translator is
    a single artist. When several artists share the same key, the canonical
    one is the artist having a wikidata_id, then the one with the most linked
    products, then the smallest artist_id. Artists without any linked product
    are dropped.

    Args:
        preproc_artist_alias_df: artist aliases with artist_id, offer_category_id
            and the order-insensitive name key.
        product_artist_link_df: existing product-artist links.
        artist_df: existing artists, optionally with a wikidata_id column.

    Returns:
        The aliases of the canonical artists, without the artist_type column,
        with one row per (offer_category_id, name key).
    """
    N_PRODUCTS_LINKED_COLUMN = "n_products_linked"
    HAS_WIKIDATA_ID_COLUMN = "has_wikidata_id"

    artist_ids_with_wikidata_id = (
        set(artist_df.loc[lambda df: df[WIKIDATA_ID_KEY].notna(), ARTIST_ID_KEY])
        if artist_df is not None and WIKIDATA_ID_KEY in artist_df.columns
        else set()
    )
    artist_statistics_df = (
        product_artist_link_df.groupby(ARTIST_ID_KEY)
        .agg({PRODUCT_ID_KEY: "nunique"})
        .rename(columns={PRODUCT_ID_KEY: N_PRODUCTS_LINKED_COLUMN})
    )
    return (
        preproc_artist_alias_df.drop(columns=[ARTIST_TYPE_KEY], errors="ignore")
        .merge(artist_statistics_df, on=ARTIST_ID_KEY)
        .assign(
            **{
                HAS_WIKIDATA_ID_COLUMN: lambda df: df[ARTIST_ID_KEY].isin(
                    artist_ids_with_wikidata_id
                )
            }
        )
        .sort_values(
            by=[
                *ARTIST_IDENTITY_KEYS,
                HAS_WIKIDATA_ID_COLUMN,
                N_PRODUCTS_LINKED_COLUMN,
                ARTIST_ID_KEY,
            ],
            ascending=[True, True, False, False, True],
        )
        .drop_duplicates(subset=ARTIST_IDENTITY_KEYS, keep="first")
        .drop(columns=[N_PRODUCTS_LINKED_COLUMN, HAS_WIKIDATA_ID_COLUMN])
    )


def match_artist_on_offer_names(
    products_to_link_df: pd.DataFrame,
    artist_alias_df: pd.DataFrame,
    product_artist_link_df: pd.DataFrame,
    artist_df: pd.DataFrame | None = None,
):
    """
    Match artists with products based on offer names using both raw and preprocessed matching.
    This function applies preprocessing to artist names and attempts matching.
    Products are matched on (offer_category_id, order-insensitive name key) only:
    the product artist_type is kept on the link but does not split artists.
    Args:
        products_to_link_df (pd.DataFrame): DataFrame containing products that need to be linked
            to artists. Must contain columns for artist_name, artist_type, and offer_category_id.
        artist_alias_df (pd.DataFrame): DataFrame containing artist aliases and their corresponding
            artist_ids. Must contain columns for artist_name, offer_category_id, and artist_id.
        product_artist_link_df (pd.DataFrame): existing product-artist links.
        artist_df (pd.DataFrame | None): existing artists with wikidata_id, used to choose the
            canonical artist among artists sharing a name key (see `select_canonical_artist_alias`).
    Returns:
        tuple: A tuple containing three DataFrames:
            - preproc_linked_products_df: Products successfully matched using preprocessed offer names
            - preproc_unlinked_products_df: Products that remain unmatched after both attempts
    """
    # Preprocess artist names for matching
    logger.info(
        f"Preprocessing {len(products_to_link_df)} products and {len(artist_alias_df)} artist_aliases..."
    )
    preproc_products_to_link_df = products_to_link_df.pipe(
        prepare_artist_names_for_matching
    ).drop_duplicates()
    preproc_artist_alias_df = artist_alias_df.pipe(prepare_artist_names_for_matching)

    preproc_filtered_artist_alias_df = select_canonical_artist_alias(
        preproc_artist_alias_df=preproc_artist_alias_df,
        product_artist_link_df=product_artist_link_df,
        artist_df=artist_df,
    )
    logger.info(
        f"...Done {len(preproc_products_to_link_df)} products and {len(preproc_filtered_artist_alias_df)} artist_aliases after preprocessing."
    )

    # Match artists with products to link on preproc offer_names
    # (word-order-insensitive: "verdon john" matches "john verdon")
    logger.info("Matching products on preprocessed offer names...")
    preproc_matched_df = preproc_products_to_link_df.merge(
        preproc_filtered_artist_alias_df.loc[:, [ARTIST_ID_KEY, *ARTIST_IDENTITY_KEYS]],
        how="left",
        on=ARTIST_IDENTITY_KEYS,
    )
    preproc_linked_products_df = preproc_matched_df.loc[lambda df: df.artist_id.notna()]
    preproc_unlinked_products_df = (
        preproc_matched_df.loc[lambda df: df.artist_id.isna()]
        .drop_duplicates()
        .drop(columns=[ARTIST_ID_KEY])
    )

    # Logging
    logger.info(
        f"...Matched {len(preproc_linked_products_df)} products on already existing artists."
        f" {len(preproc_unlinked_products_df)} products remain unmatched."
    )

    return (preproc_linked_products_df, preproc_unlinked_products_df)


def build_added_links_df(
    preproc_linked_products_df: pd.DataFrame,
    preproc_unlinked_products_df: pd.DataFrame,
    exploded_artist_alias_df: pd.DataFrame,
) -> pd.DataFrame:
    """
    Build the product-artist links to add, to existing and to new artists.

    - Products already matched to an existing artist are kept as is
      (comment `linked_to_existing_artist`).
    - Unlinked products are joined to the new artists on the order-insensitive
      name key and offer category (comment `linked_to_new_artist`); the link
      keeps the product artist_type.

    Links are deduplicated on PRODUCTS_KEYS (offer_product_id, artist_id,
    artist_type), since a product can have several raw artist names matching the
    same artist. Links to existing artists take precedence.

    Args:
        preproc_linked_products_df: products matched to existing artists.
        preproc_unlinked_products_df: preprocessed products not matched to an
            existing artist.
        exploded_artist_alias_df: new artists with one row per alias.

    Returns:
        The links to add, with PRODUCTS_KEYS, `action` and `comment` columns.
    """
    links_to_existing_artists_df = (
        preproc_linked_products_df.filter(PRODUCTS_KEYS)
        .assign(
            **{ACTION_KEY: Action.add, COMMENT_KEY: Comment.linked_to_existing_artist}
        )
        .drop_duplicates()
    )
    links_to_new_artists_df = (
        preproc_unlinked_products_df.pipe(add_order_insensitive_name_key)
        .merge(
            exploded_artist_alias_df.pipe(add_order_insensitive_name_key)
            .loc[:, [ARTIST_ID_KEY, *ARTIST_IDENTITY_KEYS]]
            .drop_duplicates(),
            how="left",
            on=ARTIST_IDENTITY_KEYS,
        )
        .filter(PRODUCTS_KEYS)
        .assign(**{ACTION_KEY: Action.add, COMMENT_KEY: Comment.linked_to_new_artist})
        .drop_duplicates()
    )
    return pd.concat(
        [links_to_existing_artists_df, links_to_new_artists_df]
    ).drop_duplicates(subset=PRODUCTS_KEYS, keep="first")


def create_artists_tables(
    preproc_unlinked_products_df: pd.DataFrame,
    exploded_artist_alias_df: pd.DataFrame,
    products_to_remove_df=None,
    preproc_linked_products_df=None,
    artist_df=None,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Create delta tables for products artist links and artists with action tracking.
    This function processes various product and artist dataframes to create delta tables
    that track additions and removals for database synchronization purposes.
    Args:
        preproc_unlinked_products_df (pd.DataFrame): DataFrame containing preprocessed
            products that need to be linked to new artists.
        exploded_artist_alias_df (pd.DataFrame): DataFrame containing artist information
            with exploded aliases for new artists to be created.
        products_to_remove_df (pd.DataFrame, optional): DataFrame containing products to be removed
            from the linked products table. Defaults to empty DataFrame.
        preproc_linked_products_df (pd.DataFrame, optional): DataFrame containing preprocessed
            products that have been linked to existing artists. Defaults to empty DataFrame.
        artist_df (pd.DataFrame, optional): DataFrame containing existing artists to avoid
            duplicating when creating new artists. Defaults to empty DataFrame with ARTIST_ID_KEY column.
    Returns:
        tuple[pd.DataFrame, pd.DataFrame]: A tuple containing:
            - delta_product_df: DataFrame with product changes including action tracking
              (add/remove) and comments describing the operation type.
            - delta_artist_df: DataFrame with new artists to be added, deduplicated
              and sorted by artist_id, wikidata_id, img, and artist_description.
    Note:
        All returned dataframes include 'action' and 'comment' columns for tracking
        the type of operation being performed.
    """
    # Initialize empty DataFrames if None
    if products_to_remove_df is None:
        products_to_remove_df = pd.DataFrame(columns=PRODUCTS_KEYS)
    if preproc_linked_products_df is None:
        preproc_linked_products_df = pd.DataFrame(columns=PRODUCTS_KEYS)
    if artist_df is None:
        artist_df = pd.DataFrame(columns=[ARTIST_ID_KEY])

    added_links_df = build_added_links_df(
        preproc_linked_products_df=preproc_linked_products_df,
        preproc_unlinked_products_df=preproc_unlinked_products_df,
        exploded_artist_alias_df=exploded_artist_alias_df,
    )

    delta_product_artist_link_df = pd.concat(
        [
            products_to_remove_df.filter(PRODUCTS_KEYS).assign(
                **{ACTION_KEY: Action.remove, COMMENT_KEY: Comment.removed_linked}
            ),
            added_links_df,
        ],
        ignore_index=True,
    )
    delta_artist_df = (
        exploded_artist_alias_df.sort_values(
            by=[
                ARTIST_ID_KEY,
                WIKIDATA_ID_KEY,
                IMG_KEY,
                ARTIST_DESCRIPTION_KEY,
            ]
        )
        .assign(
            artist_name=lambda df: df[POSTPROCESSED_ARTIST_NAME_KEY]
        )  # Replace artist_name by postprocessed_artist_name so that it is well formatted
        .loc[lambda df: ~df.artist_id.isin(artist_df.artist_id.unique()), ARTISTS_KEYS]
        .drop_duplicates()
        .assign(**{ACTION_KEY: Action.add, COMMENT_KEY: Comment.new_artist})
    )

    logger.info(f"Created {len(delta_artist_df)} new artists.")
    logger.info(f"Created {len(delta_product_artist_link_df)} product-artist links.")

    return (
        delta_product_artist_link_df,
        delta_artist_df,
    )


def perform_wikidata_category_matching(
    new_artist_clusters_df: pd.DataFrame,
    wiki_df: pd.DataFrame,
) -> pd.DataFrame:
    """
    Performs category and namesake-based matching of artist clusters against Wikidata.

    Args:
        new_artist_clusters_df (pd.DataFrame): DataFrame containing artist clusters
            with artist names to be matched. Must contain ARTIST_NAME_TO_MATCH_KEY column.
        wiki_df (pd.DataFrame): DataFrame containing Wikidata information.
            Must contain 'artist_name', 'raw_alias', and category indicator columns.

    Returns:
        pd.DataFrame: DataFrame containing all artist clusters after category matching,
            including unmatched clusters (with NaN wikidata_id).
    """
    # 1. Preprocess to use wikidata matching functions.
    # The join key `alias` is word-order-insensitive (sorted tokens) on both
    # sides, so "Grafton Sue" matches the Wikidata alias "Sue Grafton".
    wiki_df = (
        wiki_df.rename(
            columns={
                "artist_name": "wiki_artist_name",
            }
        )
        .assign(
            alias_name_to_match=lambda df: df.raw_alias.apply(extract_artist_name),
        )
        .loc[lambda df: (df.alias_name_to_match != "") & df.alias_name_to_match.notna()]
        .assign(
            alias=lambda df: df.alias_name_to_match.map(
                build_order_insensitive_name_key
            ),
        )
        .loc[lambda df: df.alias.notna()]
    )
    new_artist_clusters_df = new_artist_clusters_df.assign(
        alias=lambda df: df[ARTIST_NAME_TO_MATCH_KEY].map(
            build_order_insensitive_name_key
        )
    )
    matched_namesakes_df = (
        match_namesakes_per_category(new_artist_clusters_df, wiki_df)
        .loc[lambda df: df[WIKIDATA_ID_KEY].notna()]
        .assign(has_namesake=True)
    )

    # 2. Match artists on wikidata for artists with no namesake
    logger.info(f"Matching {len(new_artist_clusters_df)} artists with Wikidata...")
    matched_without_namesake_df = (
        match_per_category_no_namesakes(new_artist_clusters_df, wiki_df)
        .assign(has_namesake=False)
        .loc[
            lambda df: (
                ~df[ARTIST_ID_KEY].isin(matched_namesakes_df[ARTIST_ID_KEY].unique())
            )
        ]
    )

    # 3. Reconciliate matching
    matched_df = pd.concat(
        [matched_without_namesake_df, matched_namesakes_df]
    ).reset_index(drop=True)

    return matched_df


def match_artists_with_wikidata(
    new_artist_clusters_df: pd.DataFrame,
    wiki_df: pd.DataFrame,
    artist_with_wiki_ids_df: pd.DataFrame = None,
) -> pd.DataFrame:
    """
    Matches new artist clusters with existing Wikidata entries to assign consistent artist IDs.
    This function performs a multi-step matching process to link new artist clusters with
    Wikidata entries, handling both artists with and without namesakes. It then creates
    or reuses artist IDs to ensure consistent identification across the system.
    Args:
        new_artist_clusters_df (pd.DataFrame): DataFrame containing new artist clusters
            with artist names to be matched. Must contain ARTIST_NAME_TO_MATCH_KEY column.
        artist_with_wiki_ids_df (pd.DataFrame | None): DataFrame containing artists which have wiki_ids
            already assigned in the applicative database. If None, an empty DataFrame is used.
            Must contain ARTIST_ID_KEY and WIKI_ID_KEY columns.
        wiki_df (pd.DataFrame): DataFrame containing Wikidata information with artist
            names and metadata. Must contain 'alias_name_to_match' column.
    Returns:
        pd.DataFrame: A DataFrame with matched artists containing:
            - artist_id: Unique identifier for the artist (existing or newly generated)
            - postprocessed_artist_name: Cleaned and title-cased artist name
            - has_namesake: Boolean indicating if the artist has namesakes
            - Other relevant matching metadata
            The DataFrame is exploded by artist name and deduplicated.
    Note:
        * The function uses a "hack" approach by temporarily renaming columns to 'alias'
            to work with existing wikidata matching functions (match_namesakes_per_category
            and match_per_category_no_namesakes).
        * If none, we assume no existing artists are present.
    """

    if artist_with_wiki_ids_df is None:
        artist_with_wiki_ids_df = pd.DataFrame(
            columns=[ARTIST_ID_KEY, ARTIST_WIKI_ID_KEY]
        )

    matched_df = perform_wikidata_category_matching(new_artist_clusters_df, wiki_df)

    # 4. wikidata_id to artist_id mapping
    new_mapping_df = (
        pd.Series(
            list(
                set(matched_df[WIKIDATA_ID_KEY]).difference(
                    set(artist_with_wiki_ids_df[WIKIDATA_ID_KEY])
                )
            )
        )
        .to_frame(WIKIDATA_ID_KEY)
        .assign(
            artist_id=lambda df: df[WIKIDATA_ID_KEY].apply(lambda x: str(uuid.uuid4()))
        )
    )
    wiki_to_artist_mapping = (
        pd.concat([artist_with_wiki_ids_df, new_mapping_df])
        .dropna()
        .set_index(WIKIDATA_ID_KEY)[ARTIST_ID_KEY]
        .to_dict()
    )

    # 5. Remap matched_df with wiki_to_artist_mapping
    matched_with_ids_df = matched_df.assign(
        **{
            ARTIST_ID_KEY: lambda df: (
                df[WIKIDATA_ID_KEY]
                .map(wiki_to_artist_mapping)
                .fillna(df[ARTIST_ID_KEY])
            ),
        },
        postprocessed_artist_name=lambda df: df.wiki_artist_name.fillna(
            df[ARTIST_NAME_TO_MATCH_KEY]
        ).apply(lambda s: s.title()),
    ).sort_values(by=ARTIST_ID_KEY)

    logger.info(
        f"...Matched {len(matched_with_ids_df[WIKIDATA_ID_KEY].dropna().unique())} new artist clusters with Wikidata entries."
    )

    # 6. Explode artist names and drop duplicates to output artist aliases
    return (
        matched_with_ids_df.rename(columns={"artist_name_set": ARTIST_NAME_KEY})
        .explode(ARTIST_NAME_KEY)
        .drop_duplicates()
    )


def match_per_category_no_namesakes(
    artists_df: pd.DataFrame,
    wikidata_df: pd.DataFrame,
) -> pd.DataFrame:
    """
    Matches artists from a DataFrame with Wikidata entries per category, excluding namesakes.
    Args:
        artists_df (pd.DataFrame): DataFrame containing artist data with a column 'offer_category_id' and 'alias'.
        wikidata_df (pd.DataFrame): DataFrame containing Wikidata artist data with a column 'alias' and category columns.
    Returns:
        pd.DataFrame: DataFrame with matched artists per category, excluding namesakes.
    """
    matched_df_list = []
    for pass_category, wiki_category in CATEGORY_MAPPING.items():
        # Select artist df for current category
        artists_per_category_df = artists_df.loc[
            lambda df, pass_category=pass_category: (
                df.offer_category_id == pass_category
            )
        ]

        # Select wikidata artists for current category (remove namesaked ones)
        wiki_per_category_no_ns_df = wikidata_df.loc[
            lambda df, wiki_category=wiki_category: df.loc[:, wiki_category].any(axis=1)
        ].loc[lambda df: ~df.alias.duplicated(keep=False)]

        matched_df_list.append(
            pd.merge(
                artists_per_category_df,
                wiki_per_category_no_ns_df,
                on="alias",
                how="left",
            )
        )
    return pd.concat(matched_df_list)


def match_namesakes_per_category(
    artists_df: pd.DataFrame,
    wikidata_df: pd.DataFrame,
) -> pd.DataFrame:
    """
    Matches artists with the same name (namesakes) per category between two dataframes: artists_df and wikidata_df.
    Args:
        artists_df (pd.DataFrame): DataFrame containing artist data with at least 'offer_category_id' and 'alias' columns.
        wikidata_df (pd.DataFrame): DataFrame containing Wikidata artist data with at least 'alias' column and category columns.
    Returns:
        pd.DataFrame: DataFrame containing matched artists with the best Wikidata entry per alias for each category.
    """

    def _select_best_wiki_per_alias(df: pd.DataFrame) -> pd.DataFrame:
        return df.sort_values(
            by=["alias", "alias_matching_score", "gkg"], ascending=False
        ).drop_duplicates(subset="alias")

    # Build matching score per alias
    wikidata_df = wikidata_df.assign(
        alias_matching_score=lambda df: (
            df.matching_score + 0.5 * (df.wiki_artist_name == df.raw_alias).astype(int)
        )
    )

    # For each category, select the best wikidata entry per alias (keep namesakes) and match with artists_df
    matched_df_list = []
    for pass_category, wiki_categories in CATEGORY_MAPPING.items():
        # Select artist df for current category
        artists_per_category_df = artists_df.loc[
            lambda df, pass_category=pass_category: (
                df.offer_category_id == pass_category
            )
        ]

        # Select namesaked wikidata artists for current category
        wiki_per_category_with_ns_df = (
            wikidata_df.loc[
                lambda df, wiki_categories=wiki_categories: df.loc[
                    :, wiki_categories
                ].any(axis=1)
            ]
            .loc[lambda df: df.alias.duplicated(keep=False)]
            .pipe(_select_best_wiki_per_alias)
        )

        # Select the best wiki artist per alias
        selected_wiki_per_category_df = wiki_per_category_with_ns_df.pipe(
            _select_best_wiki_per_alias
        )

        matched_df_list.append(
            pd.merge(
                artists_per_category_df,
                selected_wiki_per_category_df,
                on="alias",
                how="left",
            )
        )
    return pd.concat(matched_df_list)
