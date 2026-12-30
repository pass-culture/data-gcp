"""The report's common table, per level: one row per candidate member, its group before the run and after it.

See docs/design/observability.md, section 2. Nothing is stored between runs: the input is each candidate's group and
link_method in the previous mapping (as the candidates export sees it), the output is this run's links. At the item
level a member is an offer and a group an item; at the work level (plan step 6), an item and a work.
"""

import pandas as pd

from src.reporting.levels import ReportLevel, WorkflowTraits

UNLINKED = "unlinked"
# Left-side split of UNLINKED in the workflow alluvial.
NEW_MEMBERS = "new"
OLD_UNLINKED = "old unlinked"
# Optional candidate columns added by the export for the report (linkage_item_candidates_data.sql).
IS_NEW_COLUMN = "is_new_offer"
PREVIOUS_LINKED_AT_COLUMN = "previous_linked_at"
FRAME_COLUMNS = [
    "member_id",
    "group_in",
    "workflow_in",
    "group_out",
    "workflow_out",
    "is_new",
    "previous_linked_at",
]


def candidate_columns(level: ReportLevel) -> list[str]:
    """Columns the report always reads from the level's candidates."""
    return [
        level.candidate_id_column,
        level.previous_group_column,
        *level.label_columns,
    ]


def optional_columns(level: ReportLevel) -> list[str]:
    """Columns read when the export has them: without them, what needs them is skipped or approximated."""
    return [level.previous_method_column, IS_NEW_COLUMN, PREVIOUS_LINKED_AT_COLUMN]


def workflow_of(
    previous_methods: pd.Series | None,
    previous_groups: pd.Series,
    workflows: list[WorkflowTraits],
) -> pd.Series:
    """Workflow of each previous link: from its link_method, else from its group id prefix.

    The prefix is only a fallback, for exports without the column and for mapping rows without a link_method
    (written before #6127): a workflow may create several kinds of id (EAN: product-* or ean-*). A link_method
    that none of the run's workflows has (a removed workflow) is kept as is, so that it shows.

    >>> traits = [WorkflowTraits("product", "product_linkage", "product-", False, True, False, True, "s"),
    ...           WorkflowTraits("ean", "ean_linkage", "ean-", False, False, False, False, "s")]
    >>> groups = pd.Series(["product-1", "product-2", "offer-3", "x", "product-5"])
    >>> workflow_of(pd.Series(["product_linkage", "ean_linkage", None, "old_method", None]), groups, traits).tolist()
    ['product', 'ean', 'unlinked', 'old_method', 'product']
    >>> workflow_of(None, groups, traits).tolist()
    ['product', 'product', 'unlinked', 'unlinked', 'product']
    """
    by_prefix = pd.Series(UNLINKED, index=previous_groups.index)
    for traits in workflows:
        by_prefix[previous_groups.str.startswith(traits.id_prefix)] = traits.name
    if previous_methods is None:
        return by_prefix
    by_method = {traits.link_method: traits.name for traits in workflows}
    return previous_methods.map(by_method).fillna(previous_methods).fillna(by_prefix)


def build_frame(
    candidates: pd.DataFrame,
    links: dict[str, pd.DataFrame],
    level: ReportLevel,
    workflows: list[WorkflowTraits],
) -> pd.DataFrame:
    """One row per candidate member: group and workflow before (group_in) and after (group_out) the run.

    Args:
        candidates (pd.DataFrame): The level's candidates: candidate_columns(level), and the optional_columns(level)
            the export has.
        links (dict[str, pd.DataFrame]): Each workflow's links contract, by workflow name.
        level (ReportLevel): The level.
        workflows (list[WorkflowTraits]): The level's workflows in this run.

    Returns:
        pd.DataFrame: FRAME_COLUMNS, then the level's label columns. A member no workflow links is its own group
        (group_out = its candidate id, workflow_out = unlinked).

    Raises:
        ValueError: a member is in the links of two workflows (each workflow takes the previous one's unmatched
            members or other subcategories, so this is a bug upstream).

    >>> from src.reporting.levels import ITEM_LEVEL
    >>> traits = [WorkflowTraits("product", "product_linkage", "product-", False, True, False, True, "s")]
    >>> candidates = pd.DataFrame({"item_id": ["offer-1", "offer-2"], "previous_item_id": ["product-9", None],
    ...     "offer_name": ["a", "b"], "offer_subcategory_id": ["LIVRE_PAPIER"] * 2})
    >>> links = {"product": pd.DataFrame({"offer_id": ["2"], "item_id": ["product-9"]})}
    >>> frame = build_frame(candidates, links, ITEM_LEVEL, traits)
    >>> frame[["member_id", "group_in", "workflow_in", "group_out", "workflow_out"]].to_numpy().tolist()
    [['1', 'product-9', 'product', 'offer-1', 'unlinked'], ['2', 'offer-2', 'unlinked', 'product-9', 'product']]
    """
    frame = candidates.drop_duplicates(level.candidate_id_column).copy()
    candidate_ids = frame[level.candidate_id_column].astype(str)
    frame["member_id"] = candidate_ids.str.removeprefix(level.member_prefix)
    frame["group_in"] = frame[level.previous_group_column].fillna(candidate_ids)

    linked = pd.concat(
        [
            link[[level.member_column, level.group_column]].assign(workflow_out=name)
            for name, link in links.items()
        ],
        ignore_index=True,
    ).rename(
        columns={level.member_column: "member_id", level.group_column: "group_out"}
    )
    linked["member_id"] = linked["member_id"].astype(str)
    twice = linked.loc[linked["member_id"].duplicated(), "member_id"]
    if len(twice):
        raise ValueError(
            f"{len(twice)} {level.members} are in the links of two workflows, e.g. {twice.head(3).tolist()}"
        )

    # One row per candidate on the left (deduplicated), one link per member on the right (checked above).
    frame = frame.merge(linked, on="member_id", how="left", validate="one_to_one")
    frame["group_out"] = frame["group_out"].fillna(
        frame[level.candidate_id_column].astype(str)
    )
    frame["workflow_out"] = frame["workflow_out"].fillna(UNLINKED)
    frame["workflow_in"] = workflow_of(
        frame[level.previous_method_column]
        if level.previous_method_column in frame
        else None,
        frame["group_in"],
        workflows,
    )
    frame["is_new"] = (
        frame[IS_NEW_COLUMN].fillna(False).astype(bool)
        if IS_NEW_COLUMN in frame
        else False
    )
    frame["previous_linked_at"] = (
        pd.to_datetime(frame[PREVIOUS_LINKED_AT_COLUMN]).dt.date
        if PREVIOUS_LINKED_AT_COLUMN in frame
        else None
    )
    return frame[FRAME_COLUMNS + list(level.label_columns)].reset_index(drop=True)
