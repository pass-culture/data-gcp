"""Inside a workflow (group lifecycle) and between workflows (member flows): docs/design/observability.md.

Inside a workflow, every group is classified by comparing its members before the run (group_in) and after it
(group_out). Between workflows, the members that changed workflow are counted. Both work on the frame of
src/reporting/frame.py, whatever the level: offers in items, or items in works.
"""

import pandas as pd

from src.reporting.frame import NEW_MEMBERS, OLD_UNLINKED, UNLINKED

# Order of the rules: the first that applies wins (merged, split and renamed only for mergeable workflows).
CATEGORIES = [
    "merged",
    "split",
    "renamed",
    "created",
    "died",
    "constant",
    "swapped",
    "grew",
    "shrank",
]
# export_stats reasons of members that are not candidates but keep their link in the mapping: kept, not departures.
KEPT_REASONS = ("preserved",)
SIZE_BUCKETS = ["absent", "1", "2", "3–4", "5–9", "10–19", "20–49", "50+"]
_BUCKET_EDGES = [-1, 0, 1, 2, 4, 9, 19, 49, float("inf")]


def size_bucket(sizes: pd.Series) -> pd.Series:
    """Size bucket of each group size; 0 is `absent`.

    >>> size_bucket(pd.Series([0, 1, 2, 3, 9, 10, 60])).tolist()
    ['absent', '1', '2', '3–4', '5–9', '10–19', '50+']
    """
    return pd.cut(sizes, bins=_BUCKET_EDGES, labels=SIZE_BUCKETS).astype(str)


def split_kept(not_candidates: dict[str, int]) -> tuple[int, dict[str, int]]:
    """Members kept in the mapping without recompute, and the real departures by reason (zeros dropped).

    >>> split_kept({"preserved": 5, "deleted": 2, "event": 0})
    (5, {'deleted': 2})
    """
    kept = sum(int(not_candidates.get(reason, 0)) for reason in KEPT_REASONS)
    left = {
        reason: int(n)
        for reason, n in not_candidates.items()
        if n and reason not in KEPT_REASONS
    }
    return kept, left


def _overlap(frame: pd.DataFrame, workflow: str) -> pd.DataFrame:
    """Members linked by `workflow` both before and after the run, counted by (group_in, group_out)."""
    stay = frame[(frame.workflow_in == workflow) & (frame.workflow_out == workflow)]
    return stay.groupby(["group_in", "group_out"]).size().rename("n").reset_index()


def classify_groups(
    frame: pd.DataFrame, workflow: str, mergeable: bool
) -> pd.DataFrame:
    """Category of every group of `workflow`, and its delta (members after - members before).

    Args:
        frame (pd.DataFrame): The report frame (build_frame).
        workflow (str): The workflow whose groups are classified.
        mergeable (bool): WorkflowTraits.mergeable: its groups can merge, split or be renamed.

    Returns:
        pd.DataFrame: One row per group (index: group id): n_in, n_out, category, delta. A renamed group is one
        row, under its new id, with the members of its old id as n_in. The deltas add up to
        (members linked by `workflow` after) - (members linked by `workflow` before).

    >>> frame = pd.DataFrame({
    ...     "group_in":  ["p1", "p1", "p2", "offer-4", "p3"],
    ...     "group_out": ["p1", "p1", "p2", "p2", "offer-5"],
    ...     "workflow_in": ["product"] * 3 + ["unlinked", "product"],
    ...     "workflow_out": ["product"] * 4 + ["unlinked"]})
    >>> classify_groups(frame, "product", mergeable=False)["category"].sort_index().to_dict()
    {'p1': 'constant', 'p2': 'grew', 'p3': 'died'}
    """
    n_in = frame[frame.workflow_in == workflow].groupby("group_in").size()
    n_out = frame[frame.workflow_out == workflow].groupby("group_out").size()
    overlap = _overlap(frame, workflow)
    same = overlap[overlap.group_in == overlap.group_out].set_index("group_in")["n"]

    groups = pd.DataFrame(index=n_in.index.union(n_out.index))
    groups["n_in"] = n_in.reindex(groups.index).fillna(0).astype(int)
    groups["n_out"] = n_out.reindex(groups.index).fillna(0).astype(int)
    groups["same"] = same.reindex(groups.index).fillna(0).astype(int)
    groups["category"] = None

    if mergeable:
        sources = overlap.groupby("group_out").group_in.nunique()
        targets = overlap.groupby("group_in").group_out.nunique()
        groups.loc[groups.index.isin(sources[sources >= 2].index), "category"] = (
            "merged"
        )
        is_split = groups.index.isin(targets[targets >= 2].index) & (groups.n_in > 0)
        groups.loc[is_split & groups.category.isna(), "category"] = "split"
        # Renamed: a new id whose majority comes from one old id that has disappeared (its anchor left).
        dominant = (
            overlap.sort_values("n", ascending=False)
            .drop_duplicates("group_out")
            .set_index("group_out")
        )
        new_ids = groups.index[
            (groups.n_in == 0) & (groups.n_out > 0) & groups.category.isna()
        ]
        renamed = dominant.reindex(new_ids).dropna()
        renamed = renamed[
            (renamed.n > groups.loc[renamed.index, "n_out"].to_numpy() / 2)
            & (groups.reindex(renamed.group_in).n_out.to_numpy() == 0)
        ]
        renamed = renamed[~renamed.group_in.duplicated()]
        groups.loc[renamed.index, "category"] = "renamed"
        groups.loc[renamed.index, "n_in"] = groups.loc[
            renamed.group_in, "n_in"
        ].to_numpy()
        groups = groups.drop(index=renamed.group_in.to_numpy())

    todo = groups.category.isna()
    groups.loc[todo & (groups.n_in == 0), "category"] = "created"
    groups.loc[todo & (groups.n_out == 0) & (groups.n_in > 0), "category"] = "died"
    both = groups.category.isna()
    equal = groups.n_in == groups.n_out
    groups.loc[both & equal & (groups.same == groups.n_in), "category"] = "constant"
    groups.loc[both & equal & (groups.same != groups.n_in), "category"] = "swapped"
    groups.loc[both & (groups.n_out > groups.n_in), "category"] = "grew"
    groups.loc[both & (groups.n_out < groups.n_in), "category"] = "shrank"
    groups["delta"] = groups.n_out - groups.n_in
    return groups.drop(columns="same")


def bridge(
    frame: pd.DataFrame,
    workflow: str,
    groups: pd.DataFrame,
    not_candidates: dict[str, int],
) -> dict:
    """Bridge chart data of `workflow`: members before, departures, group category deltas, members after.

    Args:
        frame (pd.DataFrame): The report frame.
        workflow (str): The workflow.
        groups (pd.DataFrame): classify_groups(frame, workflow, ...).
        not_candidates (dict[str, int]): Members the workflow linked in the previous mapping that are not
            candidates of this run, by reason (export_stats). KEPT_REASONS (preserved links) stay in the
            mapping with the same group: they are counted in start and end, not as departures.

    Returns:
        dict: start (members linked before, candidates or not), kept (preserved, not recomputed),
        left_the_pipeline (real departures by reason), categories (groups, delta, members_in, members_out per
        category), moved_inside (members that changed group without leaving the workflow; they cancel out in the
        deltas), end (members linked after, kept included). start - left + sum(deltas) = end.

    >>> frame = pd.DataFrame({"group_in": ["p1", "p2"], "group_out": ["p1", "offer-2"],
    ...     "workflow_in": ["product"] * 2, "workflow_out": ["product", "unlinked"]})
    >>> groups = classify_groups(frame, "product", mergeable=False)
    >>> result = bridge(frame, "product", groups, {"preserved": 10, "deleted": 3})
    >>> result["start"], result["kept"], result["left_the_pipeline"], result["end"]
    (15, 10, {'deleted': 3}, 11)
    """
    candidates_before = int((frame.workflow_in == workflow).sum())
    kept, left = split_kept(not_candidates)
    end = int((frame.workflow_out == workflow).sum()) + kept
    categories = (
        groups.groupby("category")
        .agg(
            groups=("delta", "size"),
            delta=("delta", "sum"),
            members_in=("n_in", "sum"),
            members_out=("n_out", "sum"),
        )
        .reindex(CATEGORIES)
        .dropna()
        .astype(int)
    )
    stay = frame[(frame.workflow_in == workflow) & (frame.workflow_out == workflow)]
    result = {
        "start": candidates_before + kept + sum(left.values()),
        "kept": kept,
        "left_the_pipeline": left,
        "categories": categories.to_dict(orient="index"),
        "moved_inside": int((stay.group_in != stay.group_out).sum()),
        "end": end,
    }
    total = result["start"] - sum(left.values()) + int(categories.delta.sum())
    if total != end:
        raise AssertionError(f"{workflow} bridge does not add up: {total} != {end}")
    return result


def size_transitions(frame: pd.DataFrame, workflow: str) -> dict:
    """Size bucket before x size bucket after of the groups of `workflow`, in groups and in members.

    Groups are paired one to one: same id first, then the largest overlap of members. An unpaired group after the
    run is `created` (row `absent`), an unpaired group before it is `died` (column `absent`). Members are counted
    after the run, before it for died groups.

    Returns:
        dict: buckets, groups and members (lists of rows, input bucket by output bucket).

    >>> frame = pd.DataFrame({"group_in": ["a", "a", "offer-3"], "group_out": ["a", "a", "b"],
    ...     "workflow_in": ["w", "w", "unlinked"], "workflow_out": ["w", "w", "w"]})
    >>> size_transitions(frame, "w")["groups"][0]  # row absent: b created with 1 member
    [0, 1, 0, 0, 0, 0, 0, 0]
    """
    n_in = frame[frame.workflow_in == workflow].groupby("group_in").size()
    n_out = frame[frame.workflow_out == workflow].groupby("group_out").size()
    pairs = _overlap(frame, workflow)
    pairs["same"] = pairs.group_in == pairs.group_out
    pairs = pairs.sort_values(["same", "n"], ascending=False)
    used_in, used_out, rows = set(), set(), []
    for pair in pairs.itertuples(index=False):
        if pair.group_in not in used_in and pair.group_out not in used_out:
            used_in.add(pair.group_in)
            used_out.add(pair.group_out)
            rows.append(
                (n_in[pair.group_in], n_out[pair.group_out], n_out[pair.group_out])
            )
    rows += [(0, n, n) for group, n in n_out.items() if group not in used_out]
    rows += [(n, 0, n) for group, n in n_in.items() if group not in used_in]
    table = pd.DataFrame(rows, columns=["n_in", "n_out", "members"])
    table["bucket_in"] = size_bucket(table.n_in)
    table["bucket_out"] = size_bucket(table.n_out)

    def matrix(aggfunc: str) -> list[list[int]]:
        return (
            table.pivot_table(
                index="bucket_in",
                columns="bucket_out",
                values="members",
                aggfunc=aggfunc,
                fill_value=0,
            )
            .reindex(index=SIZE_BUCKETS, columns=SIZE_BUCKETS, fill_value=0)
            .astype(int)
            .to_numpy()
            .tolist()
        )

    return {"buckets": SIZE_BUCKETS, "groups": matrix("size"), "members": matrix("sum")}


def workflow_flows(
    frame: pd.DataFrame, not_candidates: dict[str, dict[str, int]]
) -> list[dict]:
    """Members by (workflow before, workflow after, same group), plus the members that are not candidates.

    On the left, unlinked members are split into new and old unlinked ones. Kept members (preserved links) flow
    from their workflow to itself, same group; real departures go to `left: <reason>` nodes.

    Args:
        frame (pd.DataFrame): The report frame.
        not_candidates (dict[str, dict[str, int]]): Members that are not candidates, by workflow, then by reason.

    Returns:
        list[dict]: Records with source, target, same_group, kept and members.

    >>> frame = pd.DataFrame({"group_in": ["p1", "offer-2"], "group_out": ["p1", "offer-2"],
    ...     "workflow_in": ["product", "unlinked"], "workflow_out": ["product", "unlinked"],
    ...     "is_new": [False, True]})
    >>> flows = workflow_flows(frame, {"product": {"deleted": 3, "preserved": 4}})
    >>> [(f["source"], f["target"], f["kept"], f["members"]) for f in flows]
    [('new', 'unlinked', False, 1), ('product', 'product', False, 1), ('product', 'product', True, 4), ('product', 'left: deleted', False, 3)]
    """
    source = frame.workflow_in.where(frame.workflow_in != UNLINKED)
    source = source.fillna(frame.is_new.map({True: NEW_MEMBERS, False: OLD_UNLINKED}))
    flows = (
        frame.assign(source=source, same_group=frame.group_in == frame.group_out)
        .groupby(["source", "workflow_out", "same_group"])
        .size()
        .rename("members")
        .reset_index()
        .rename(columns={"workflow_out": "target"})
    )
    records = [
        {
            "source": row.source,
            "target": row.target,
            "same_group": bool(row.same_group),
            "kept": False,
            "members": int(row.members),
        }
        for row in flows.itertuples(index=False)
    ]
    for workflow, reasons in not_candidates.items():
        kept, left = split_kept(reasons)
        if kept:
            records.append(
                {
                    "source": workflow,
                    "target": workflow,
                    "same_group": True,
                    "kept": True,
                    "members": kept,
                }
            )
        for reason, members in left.items():
            records.append(
                {
                    "source": workflow,
                    "target": f"left: {reason}",
                    "same_group": False,
                    "kept": False,
                    "members": members,
                }
            )
    return records


def flow_metrics(
    frame: pd.DataFrame, workflows: list[str], members: str
) -> dict[str, int]:
    """Counts between workflows, logged as MLflow metrics, named after the level's members.

    >>> frame = pd.DataFrame({"workflow_in": ["product", "unlinked", "product"],
    ...     "workflow_out": ["offer_cluster", "product", "unlinked"], "is_new": [False, True, False]})
    >>> flow_metrics(frame, ["product", "offer_cluster"], "offers")
    {'offers_changed_workflow': 3, 'offers_unlinked_by_run': 1, 'offers_linked_by_run': 1, 'offers_new': 1}
    """
    was_linked = frame.workflow_in.isin(workflows)
    is_linked = frame.workflow_out.isin(workflows)
    return {
        f"{members}_changed_workflow": int(
            (was_linked & (frame.workflow_in != frame.workflow_out)).sum()
            + (~was_linked & is_linked).sum()
        ),
        f"{members}_unlinked_by_run": int((was_linked & ~is_linked).sum()),
        f"{members}_linked_by_run": int((~was_linked & is_linked).sum()),
        f"{members}_new": int(frame.is_new.sum()),
    }
