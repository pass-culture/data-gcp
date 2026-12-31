"""Report step: group categories, bridge totals, size transitions, flows, levels, on small synthetic runs."""

import dataclasses
import datetime

import pandas as pd
import pytest

from src.config import load_workflow_config, workflow_names
from src.reporting import figures
from src.reporting.frame import UNLINKED, build_frame
from src.reporting.levels import ITEM_LEVEL, LEVELS, WorkflowTraits, levels_of
from src.reporting.lifecycle import (
    CATEGORIES,
    bridge,
    classify_groups,
    flow_metrics,
    size_transitions,
    workflow_flows,
)
from src.reporting.stats import largest_groups, linked_at_timeline
from src.workflows.report import not_candidates_by_workflow

TRAITS = [
    WorkflowTraits.from_config(load_workflow_config(name))
    for name in ["product", "offer_cluster"]
]
WORKFLOWS = [traits.name for traits in TRAITS]
METHODS = {traits.name: traits.link_method for traits in TRAITS}


def make_frame(
    rows: list[tuple[str, str, str]], workflow: str, traits=TRAITS
) -> pd.DataFrame:
    """Frame from (offer_id, item_in, item_out); `offer-*` means unlinked, any other id is `workflow`'s."""
    candidates = pd.DataFrame(
        {
            "item_id": [f"offer-{offer}" for offer, _, _ in rows],
            "previous_item_id": [item_in for _, item_in, _ in rows],
            "previous_link_method": [
                None
                if item_in.startswith("offer-")
                else METHODS.get(workflow, workflow)
                for _, item_in, _ in rows
            ],
            "offer_name": "name",
            "offer_subcategory_id": "LIVRE_PAPIER",
        }
    )
    linked = [(offer, out) for offer, _, out in rows if not out.startswith("offer-")]
    links = {t.name: pd.DataFrame(columns=["offer_id", "item_id"]) for t in traits}
    links[workflow] = pd.DataFrame(linked, columns=["offer_id", "item_id"])
    return build_frame(candidates, links, ITEM_LEVEL, traits)


def categories(frame: pd.DataFrame, workflow: str) -> dict[str, str]:
    groups = classify_groups(frame, workflow, mergeable=workflow == "offer_cluster")
    return groups["category"].to_dict()


P1, P2, P3 = "product-1", "product-2", "product-3"
C = "item_cluster_o"


class TestProductCategories:
    def test_every_simple_category(self):
        frame = make_frame(
            [
                ("1", P1, P1),  # constant
                ("2", "offer-2", P2),  # created
                ("3", P3, "offer-3"),  # died
                ("4", "product-4", "product-4"),  # grew
                ("5", "offer-5", "product-4"),
                ("6", "product-6", "product-6"),  # shrank
                ("7", "product-6", "offer-7"),
                ("8", "product-8", "product-8"),  # swapped: same size, other members
                ("9", "offer-9", "product-8"),
                ("10", "product-8", "offer-10"),
            ],
            "product",
        )
        assert categories(frame, "product") == {
            P1: "constant",
            P2: "created",
            P3: "died",
            "product-4": "grew",
            "product-6": "shrank",
            "product-8": "swapped",
        }

    def test_products_never_merge(self):
        # Two old products' offers now on one product: grew and died, not merged.
        frame = make_frame([("1", P1, P1), ("2", P2, P1)], "product")
        assert categories(frame, "product") == {P1: "grew", P2: "died"}


class TestClusterCategories:
    def test_merged_before_grew(self):
        frame = make_frame(
            [("1", f"{C}1", f"{C}1"), ("2", f"{C}1", f"{C}1"), ("3", f"{C}3", f"{C}1")],
            "offer_cluster",
        )
        cats = categories(frame, "offer_cluster")
        assert cats[f"{C}1"] == "merged"
        assert cats[f"{C}3"] == "died"

    def test_split(self):
        frame = make_frame(
            [
                ("1", f"{C}1", f"{C}1"),
                ("2", f"{C}1", f"{C}1"),
                ("3", f"{C}1", f"{C}3"),
                ("4", f"{C}1", f"{C}3"),
            ],
            "offer_cluster",
        )
        cats = categories(frame, "offer_cluster")
        assert cats[f"{C}1"] == "split"
        assert cats[f"{C}3"] == "created"

    def test_renamed_when_the_anchor_left(self):
        # Offer 1 (the anchor) left the cluster: it is now named after offer 2.
        frame = make_frame(
            [
                ("1", f"{C}1", "offer-1"),
                ("2", f"{C}1", f"{C}2"),
                ("3", f"{C}1", f"{C}2"),
            ],
            "offer_cluster",
        )
        groups = classify_groups(frame, "offer_cluster", mergeable=True)
        assert groups["category"].to_dict() == {f"{C}2": "renamed"}
        assert groups.loc[f"{C}2", ["n_in", "n_out"]].tolist() == [3, 2]

    def test_no_rename_when_the_old_id_survives(self):
        frame = make_frame(
            [
                ("1", f"{C}1", f"{C}1"),
                ("2", f"{C}1", f"{C}2"),
                ("3", f"{C}1", f"{C}2"),
            ],
            "offer_cluster",
        )
        cats = categories(frame, "offer_cluster")
        assert cats == {f"{C}1": "split", f"{C}2": "created"}

    def test_every_group_gets_one_known_category(self):
        frame = make_frame(
            [
                ("1", f"{C}1", f"{C}1"),
                ("2", "offer-2", f"{C}2"),
                ("3", f"{C}3", "offer-3"),
            ],
            "offer_cluster",
        )
        assert set(categories(frame, "offer_cluster").values()) <= set(CATEGORIES)


class TestBridge:
    def test_totals_add_up_with_departures(self):
        frame = make_frame(
            [("1", P1, P1), ("2", "offer-2", P1), ("3", P2, "offer-3"), ("4", P3, P1)],
            "product",
        )
        groups = classify_groups(frame, "product", mergeable=False)
        result = bridge(frame, "product", groups, {"deleted": 5, "event": 0})
        assert result["start"] == 3 + 5
        assert result["left_the_pipeline"] == {"deleted": 5}
        assert result["end"] == 3
        assert result["moved_inside"] == 1

    def test_preserved_links_are_kept_not_departures(self):
        # The default run preserves product links: they are not candidates but stay in the mapping.
        frame = make_frame([("1", P1, P1), ("2", "offer-2", P2)], "product")
        groups = classify_groups(frame, "product", mergeable=False)
        result = bridge(frame, "product", groups, {"preserved": 100, "deleted": 2})
        assert result["kept"] == 100
        assert result["left_the_pipeline"] == {"deleted": 2}
        assert (result["start"], result["end"]) == (1 + 100 + 2, 2 + 100)
        flows = workflow_flows(frame, {"product": {"preserved": 100, "deleted": 2}})
        assert {
            (f["source"], f["target"], f["kept"], f["members"])
            for f in flows
            if f["source"] == "product"
        } == {
            ("product", "product", False, 1),
            ("product", "product", True, 100),
            ("product", "left: deleted", False, 2),
        }

    def test_members_moved_inside_cancel_out(self):
        frame = make_frame([("1", P1, P2), ("2", P2, P1)], "product")
        groups = classify_groups(frame, "product", mergeable=False)
        result = bridge(frame, "product", groups, {})
        assert result["moved_inside"] == 2
        assert result["categories"]["swapped"]["delta"] == 0


class TestSizeTransitions:
    def test_pairs_same_id_first_then_largest_overlap(self):
        frame = make_frame(
            [("1", f"{C}1", f"{C}1"), ("2", f"{C}1", f"{C}5"), ("3", f"{C}1", f"{C}5")],
            "offer_cluster",
        )
        data = size_transitions(frame, "offer_cluster")
        buckets = data["buckets"]
        assert data["groups"][buckets.index("3–4")][buckets.index("1")] == 1
        assert data["groups"][buckets.index("absent")][buckets.index("2")] == 1
        assert sum(map(sum, data["groups"])) == 2


class TestFrameAndFlows:
    def test_a_member_linked_by_two_workflows_fails(self):
        candidates = pd.DataFrame(
            {
                "item_id": ["offer-1"],
                "previous_item_id": ["offer-1"],
                "offer_name": "a",
                "offer_subcategory_id": "X",
            }
        )
        links = {
            name: pd.DataFrame({"offer_id": ["1"], "item_id": [f"{name}-1"]})
            for name in WORKFLOWS
        }
        with pytest.raises(ValueError, match="two workflows"):
            build_frame(candidates, links, ITEM_LEVEL, TRAITS)

    def test_new_members_and_departures_in_flows(self):
        frame = make_frame([("1", "offer-1", P1), ("2", P2, P2)], "product")
        frame.loc[0, "is_new"] = True
        flows = workflow_flows(frame, {"product": {"deleted": 4}, "offer_cluster": {}})
        assert {(f["source"], f["target"], f["members"]) for f in flows} == {
            ("new", "product", 1),
            ("product", "product", 1),
            ("product", "left: deleted", 4),
        }
        assert flow_metrics(frame, WORKFLOWS, "offers")["offers_linked_by_run"] == 1

    def test_departures_skip_new_members_and_unknown_methods(self):
        stats = pd.DataFrame(
            {
                "link_method": ["product_linkage", None, "other"],
                "reason": ["deleted", "new_not_entered", "x"],
                "members": [3, 2, 1],
            }
        )
        assert not_candidates_by_workflow(stats, TRAITS) == {
            "product": {"deleted": 3},
            "offer_cluster": {},
        }

    def test_linked_at_carries_over_only_on_the_same_group(self):
        frame = make_frame([("1", P1, P1), ("2", P1, P2)], "product")
        frame["previous_linked_at"] = datetime.date(2026, 12, 2)
        timeline = linked_at_timeline(frame, WORKFLOWS, datetime.date(2026, 12, 30))
        assert {(row["linked_at"], row["members"]) for row in timeline} == {
            ("2026-12-02", 1),
            ("2026-12-30", 1),
        }


class TestExtensibility:
    """A new workflow or level needs a config (and a ReportLevel for a level), not report code."""

    EAN = WorkflowTraits(
        name="ean",
        link_method="ean_linkage",
        id_prefix="ean-",
        mergeable=False,
        retrieves=False,
        self_targets=False,
        matches_targets=True,
        score_column="ean_score",
    )

    def test_every_configured_workflow_has_a_report_level(self):
        configs = [load_workflow_config(name) for name in workflow_names()]
        assert set(levels_of(configs)) <= set(LEVELS)

    def test_a_workflow_creating_two_id_kinds_is_found_by_link_method(self):
        # EAN option A creates product-* and ean-* ids: the prefix cannot tell it from the product workflow.
        traits = [*TRAITS, self.EAN]
        frame = make_frame(
            [("1", "product-1", "product-1"), ("2", "ean-978", "ean-978")],
            "ean",
            traits,
        )
        assert frame["workflow_in"].tolist() == ["ean", "ean"]
        assert categories(frame, "ean") == {
            "product-1": "constant",
            "ean-978": "constant",
        }

    def test_a_removed_workflow_stays_visible_in_flows(self):
        frame = make_frame([("1", "ean-978", "offer-1")], "ean", [*TRAITS, self.EAN])
        flows = workflow_flows(frame, {})
        assert flows == [
            {
                "source": "ean",
                "target": UNLINKED,
                "same_group": False,
                "kept": False,
                "members": 1,
            }
        ]
        figures.flows_figure(
            flows, WORKFLOWS, figures.workflow_colors(WORKFLOWS), ITEM_LEVEL
        )

    def test_a_work_level_needs_only_its_report_level(self):
        work = dataclasses.replace(
            ITEM_LEVEL,
            name="work",
            members="items",
            groups="works",
            candidate_id_column="item_id",
            member_prefix="",
            member_column="item_id",
            group_column="work_id",
            previous_group_column="previous_work_id",
            previous_method_column="previous_work_method",
            label_columns=("item_name",),
        )
        book_work = WorkflowTraits(
            "book_work", "book_work", "book-work-", True, True, True, False, "s"
        )
        candidates = pd.DataFrame(
            {
                "item_id": ["product-1", "product-2", "item_cluster_o3"],
                "previous_work_id": ["book-work-product-1", None, None],
                "previous_work_method": ["book_work", None, None],
                "item_name": ["a", "b", "c"],
            }
        )
        links = {
            "book_work": pd.DataFrame(
                {
                    "item_id": ["product-1", "product-2"],
                    "work_id": ["book-work-product-1"] * 2,
                }
            )
        }
        frame = build_frame(candidates, links, work, [book_work])
        assert frame["group_out"].tolist() == [
            "book-work-product-1",
            "book-work-product-1",
            "item_cluster_o3",
        ]
        groups = classify_groups(frame, "book_work", mergeable=True)
        assert groups["category"].to_dict() == {"book-work-product-1": "grew"}
        assert (
            flow_metrics(frame, ["book_work"], work.members)["items_linked_by_run"] == 1
        )
        table = largest_groups(
            frame, "book_work", work.label_columns, work.group_column
        )
        assert table.columns.tolist() == ["work_id", "size", "item_name"]
        figures.bridge_figure(
            {"book_work": bridge(frame, "book_work", groups, {})}, work
        )


def test_figures_build_from_the_report_data():
    frame = make_frame([("1", P1, P1), ("2", "offer-2", P2)], "product")
    colors = figures.workflow_colors(WORKFLOWS)
    groups = classify_groups(frame, "product", mergeable=False)
    figures.bridge_figure(
        {"product": bridge(frame, "product", groups, {"deleted": 1})}, ITEM_LEVEL
    )
    figures.size_transitions_figure(
        {"product": size_transitions(frame, "product")}, ITEM_LEVEL
    )
    figures.flows_figure(
        workflow_flows(frame, {"product": {}}), WORKFLOWS, colors, ITEM_LEVEL
    )
    figures.timeline_figure(
        linked_at_timeline(frame, WORKFLOWS, datetime.date(2026, 12, 30)),
        colors,
        ITEM_LEVEL,
    )
    figures.funnel_figure({"product": {"candidates": 2, "links": 2}}, colors)


def test_first_run_with_an_empty_previous_mapping():
    # prepare_linkage_tables creates an empty item_offer_mapping: every candidate is new and unlinked before.
    candidates = pd.DataFrame(
        {
            "item_id": ["offer-1", "offer-2", "offer-3"],
            "previous_item_id": ["offer-1", "offer-2", "offer-3"],
            "previous_link_method": [None] * 3,
            "is_new_offer": [True] * 3,
            "previous_linked_at": [None] * 3,
            "offer_name": "a",
            "offer_subcategory_id": "X",
        }
    )
    links = {
        "product": pd.DataFrame({"offer_id": ["1", "2"], "item_id": [P1, P1]}),
        "offer_cluster": pd.DataFrame(columns=["offer_id", "item_id"]),
    }
    frame = build_frame(candidates, links, ITEM_LEVEL, TRAITS)
    for name, traits in zip(WORKFLOWS, TRAITS):
        groups = classify_groups(frame, name, mergeable=traits.mergeable)
        bridge(frame, name, groups, {})
        size_transitions(frame, name)
    assert categories(frame, "product") == {P1: "created"}
    assert flow_metrics(frame, WORKFLOWS, "offers")["offers_new"] == 3
    timeline = linked_at_timeline(frame, WORKFLOWS, datetime.date(2026, 12, 30))
    assert timeline == [
        {"linked_at": "2026-12-30", "workflow": "product", "members": 2}
    ]
