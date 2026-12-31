"""Plotly figures of the report, drawn from the JSON data of each artifact (docs/design/observability.md).

Every figure is for one level: its titles use the level's nouns (offers and items, or items and works).
"""

import numpy as np
import plotly.graph_objects as go
from plotly.subplots import make_subplots

from src.reporting.frame import NEW_MEMBERS, OLD_UNLINKED, UNLINKED
from src.reporting.levels import ReportLevel

PALETTE = ["#4C78A8", "#F58518", "#54A24B", "#B279A2", "#72B7B2", "#EECA3B"]
GREY = "#9D9D9D"
RED = "#E45756"
GREEN = "#54A24B"
BLIND_SPOTS = (
    "Not per member: preserved links (kept, in start and end) and the members that left the candidates (deleted, "
    "re-attached outside the linkage, without embedding: the left bars and nodes) are only counts."
)


def workflow_colors(workflows: list[str]) -> dict[str, str]:
    """One colour per workflow, in LINKAGE_WORKFLOWS order; grey for unlinked, purple for new members.

    >>> workflow_colors(["product", "offer_cluster"])["product"]
    '#4C78A8'
    """
    colors = {name: PALETTE[i % len(PALETTE)] for i, name in enumerate(workflows)}
    colors.update({UNLINKED: GREY, OLD_UNLINKED: GREY, NEW_MEMBERS: "#B279A2"})
    return colors


def _footer(fig: go.Figure, text: str = BLIND_SPOTS) -> go.Figure:
    fig.add_annotation(
        text=text,
        xref="paper",
        yref="paper",
        x=0,
        y=-0.18,
        showarrow=False,
        font={"size": 10, "color": "#777"},
        align="left",
    )
    fig.update_layout(margin={"b": 90})
    return fig


def funnel_figure(
    funnels: dict[str, dict[str, int]], colors: dict[str, str]
) -> go.Figure:
    """0. Rows per step of each workflow (retrieval and matches are pairs)."""
    fig = make_subplots(rows=1, cols=len(funnels), subplot_titles=list(funnels))
    for col, (workflow, steps) in enumerate(funnels.items(), 1):
        names = [name for name in steps if name != "pairs_per_candidate"][::-1]
        fig.add_bar(
            y=names,
            x=[steps[n] for n in names],
            orientation="h",
            row=1,
            col=col,
            marker_color=colors[workflow],
            text=[f"{steps[n]:,}" for n in names],
            showlegend=False,
        )
    fig.update_layout(
        title="0. Funnel: rows per step (retrieval and matches are pairs)", height=340
    )
    return fig


def bridge_figure(bridges: dict[str, dict], level: ReportLevel) -> go.Figure:
    """1. Members of each workflow: previous mapping, departures, group category deltas, this run."""
    fig = make_subplots(rows=1, cols=len(bridges), subplot_titles=list(bridges))
    for col, (workflow, data) in enumerate(bridges.items(), 1):
        left = data["left_the_pipeline"]
        categories = [c for c in data["categories"] if c != "constant"]
        x = ["start"] + [f"left: {r}" for r in left] + categories + ["end"]
        y = (
            [data["start"]]
            + [-n for n in left.values()]
            + [data["categories"][c]["delta"] for c in categories]
            + [data["end"]]
        )
        text = (
            [f"{data['start']:,}"]
            + [f"{-n:+,}" for n in left.values()]
            + [
                f"{data['categories'][c]['delta']:+,}<br>{data['categories'][c]['groups']:,} {level.groups}"
                for c in categories
            ]
            + [f"{data['end']:,}"]
        )
        fig.add_trace(
            go.Waterfall(
                x=x,
                y=y,
                text=text,
                textposition="outside",
                measure=["absolute"] + ["relative"] * (len(x) - 2) + ["total"],
                increasing={"marker": {"color": GREEN}},
                decreasing={"marker": {"color": RED}},
                totals={"marker": {"color": GREY}},
                connector={"line": {"color": "#ccc"}},
                showlegend=False,
            ),
            row=1,
            col=col,
        )
        constant = data["categories"].get("constant", {}).get("groups", 0)
        fig.layout.annotations[col - 1].text = (
            f"{workflow}: {data.get('kept', 0):,} {level.members} kept (preserved), "
            f"{constant:,} constant {level.groups}, "
            f"{data['moved_inside']:,} {level.members} moved inside"
        )
    fig.update_layout(
        title=f"1. Bridge chart: {level.members} of each workflow, previous mapping → this run",
        height=520,
    )
    return _footer(fig)


def size_transitions_figure(
    transitions: dict[str, dict], level: ReportLevel
) -> go.Figure:
    """2. Size bucket before x after, per workflow, in groups and in members (colour: log)."""
    units = {"groups": level.groups, "members": level.members}
    titles = [f"{w}: {noun}" for w in transitions for noun in units.values()]
    fig = make_subplots(
        rows=len(transitions),
        cols=2,
        subplot_titles=titles,
        horizontal_spacing=0.12,
        vertical_spacing=0.15,
    )
    for row, (workflow, data) in enumerate(transitions.items(), 1):
        for col, unit in enumerate(units, 1):
            values = np.array(data[unit])
            fig.add_trace(
                go.Heatmap(
                    z=np.log10(values + 1),
                    x=data["buckets"],
                    y=data["buckets"],
                    text=values,
                    texttemplate="%{text:,}",
                    colorscale="Blues",
                    showscale=False,
                    hovertemplate="before %{y} → after %{x}: %{text:,}<extra></extra>",
                ),
                row=row,
                col=col,
            )
            fig.update_yaxes(
                title_text="size before", autorange="reversed", row=row, col=col
            )
            fig.update_xaxes(title_text="size after", row=row, col=col)
    fig.update_layout(
        title="2. Size transitions (row absent = created, column absent = died)",
        height=450 * len(transitions),
    )
    return fig


def flows_figure(
    flows: list[dict], workflows: list[str], colors: dict[str, str], level: ReportLevel
) -> go.Figure:
    """3. Workflow alluvial: previous mapping + new members → this run + left the pipeline.

    A previous link_method that no workflow of the run has (a removed workflow) is a node of its own.
    """
    others = sorted(
        {f["source"] for f in flows} - set(workflows) - {NEW_MEMBERS, OLD_UNLINKED}
    )
    left_nodes = workflows + others + [NEW_MEMBERS, OLD_UNLINKED]
    reasons = sorted({f["target"] for f in flows if f["target"].startswith("left: ")})
    right_nodes = workflows + [UNLINKED] + reasons
    left = {name: i for i, name in enumerate(left_nodes)}
    right = {name: i + len(left_nodes) for i, name in enumerate(right_nodes)}
    links = {"source": [], "target": [], "value": [], "color": [], "customdata": []}
    for flow in flows:
        if flow["source"] not in left or flow["target"] not in right:
            continue
        same_workflow = flow["source"] == flow["target"]
        faded = same_workflow and not flow["same_group"]
        links["source"].append(left[flow["source"]])
        links["target"].append(right[flow["target"]])
        links["value"].append(flow["members"])
        links["color"].append(
            colors.get(flow["source"], GREY) + ("44" if faded else "aa")
        )
        if flow.get("kept"):
            change = "kept, not recomputed"
        elif not same_workflow:
            change = "changed"
        elif flow["same_group"]:
            change = "same group"
        else:
            change = "other group"
        links["customdata"].append(change)
    fig = go.Figure(
        go.Sankey(
            node={
                "label": [f"{n} (before)" for n in left_nodes]
                + [f"{n} (after)" for n in right_nodes],
                "color": [colors.get(n, GREY) for n in left_nodes]
                + [colors.get(n, RED) for n in right_nodes],
                "pad": 20,
            },
            link={
                **links,
                "hovertemplate": "%{source.label} → %{target.label}<br>%{customdata}: %{value:,}<extra></extra>",
            },
        )
    )
    fig.update_layout(
        title=f"3. Workflow alluvial of {level.members} "
        f"(same workflow: solid = same {level.name}, light = other {level.name})",
        height=560,
    )
    return fig


def retrieval_figure(stats: dict[str, dict], colors: dict[str, str]) -> go.Figure:
    """6. Distance of the ANN pairs per workflow (log scale)."""
    titles = [
        f"{w}: only self {s['share_only_self']:.1%}" if "share_only_self" in s else w
        for w, s in stats.items()
    ]
    fig = make_subplots(rows=1, cols=len(stats), subplot_titles=titles)
    for col, (workflow, data) in enumerate(stats.items(), 1):
        histogram = data["distance_histogram"]
        fig.add_bar(
            x=histogram["edges"][:-1],
            y=histogram["counts"],
            marker_color=colors[workflow],
            showlegend=False,
            row=1,
            col=col,
        )
        fig.update_yaxes(type="log", row=1, col=col)
        fig.update_xaxes(title_text="cosine distance", row=1, col=col)
    fig.update_layout(title="6. Retrieval: distance of the ANN pairs", height=360)
    return fig


def timeline_figure(
    timeline: list[dict], colors: dict[str, str], level: ReportLevel
) -> go.Figure:
    """8. Links of this run by linked_at, stacked by workflow."""
    fig = go.Figure()
    for workflow in dict.fromkeys(row["workflow"] for row in timeline):
        rows = [row for row in timeline if row["workflow"] == workflow]
        fig.add_bar(
            x=[row["linked_at"] for row in rows],
            y=[row["members"] for row in rows],
            name=workflow,
            marker_color=colors[workflow],
            text=[f"{row['members']:,}" for row in rows],
        )
    fig.update_layout(
        barmode="stack",
        height=400,
        xaxis={"type": "category", "title": "linked_at"},
        title=f"8. linked_at timeline: this run's {level.members} by the date they were first linked to their "
        f"{level.name}",
    )
    return _footer(fig, "Preserved links are not candidates: they are not counted.")
