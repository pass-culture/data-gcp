"""report step: compare the run's input (previous mapping) with its output (links), log the artifacts to MLflow.

Runs once per DAG run, after the last workflow, next to build_mapping (it does not block it). What each artifact shows
is in docs/design/observability.md. It reads only GCS: the candidates, every workflow's step outputs, and the
export stats written by the DAG.

The report has one part per level of the run's workflows (src/reporting/levels.py), under report/<level>/:
a new workflow needs no change here, a new level needs its ReportLevel.
"""

import datetime
import json
import tempfile
from pathlib import Path

import gcsfs
import mlflow
import pandas as pd
import pyarrow.parquet as pq
from loguru import logger

from src.common.io import read_parquet_files_from_gcs_directory
from src.common.mlflow import resume_run
from src.config import WORKFLOWS_PATH, WorkflowConfig, load_workflow_config
from src.reporting import figures
from src.reporting.frame import (
    IS_NEW_COLUMN,
    PREVIOUS_LINKED_AT_COLUMN,
    build_frame,
    candidate_columns,
    optional_columns,
)
from src.reporting.levels import LEVELS, ReportLevel, WorkflowTraits, levels_of
from src.reporting.lifecycle import (
    bridge,
    classify_groups,
    flow_metrics,
    size_transitions,
    workflow_flows,
)
from src.reporting.stats import (
    largest_groups,
    linked_at_timeline,
    retrieval_stats,
    target_ties,
)
from src.workflows.paths import REPORT, WorkflowPaths, run_folder

FUNNEL_STEPS = ["candidates", "retrieval", "matches", "links"]
EXPORT_STATS_COLUMNS = ["link_method", "reason", "members"]
# export_stats reason of the eligible new members that did not enter the run (no embedding yet).
NEW_NOT_ENTERED = "new_not_entered"


def _parquet_files(fs: gcsfs.GCSFileSystem, folder: str) -> list[str]:
    return fs.glob(f"{folder.rstrip('/')}/*.parquet")


def _footer_rows(fs: gcsfs.GCSFileSystem, folder: str) -> int:
    """Rows of a parquet folder, from the file footers only."""
    rows = 0
    for path in _parquet_files(fs, folder):
        with fs.open(path, "rb") as file:
            rows += pq.ParquetFile(file).metadata.num_rows
    return rows


def _columns(fs: gcsfs.GCSFileSystem, folder: str) -> list[str]:
    files = _parquet_files(fs, folder)
    if not files:
        return []
    with fs.open(files[0], "rb") as file:
        return pq.ParquetFile(file).schema_arrow.names


def read_export_stats(
    fs: gcsfs.GCSFileSystem, run_path: str, level: ReportLevel
) -> pd.DataFrame:
    """The level's export stats (link_method, reason, members), or an empty table when the DAG did not write them."""
    files = fs.glob(f"{run_folder(run_path, level.export_stats_folder)}/*.ndjson")
    if not files:
        logger.warning(
            f"No export stats for level {level.name}: kept, departed and new {level.members} are not reported"
        )
        return pd.DataFrame(columns=EXPORT_STATS_COLUMNS)
    rows = []
    for path in files:
        with fs.open(path, "r") as file:
            rows += [json.loads(line) for line in file if line.strip()]
    stats = pd.DataFrame(rows, columns=EXPORT_STATS_COLUMNS)
    # BigQuery exports INT64 as JSON strings.
    stats["members"] = stats["members"].astype(int)
    return stats


def not_candidates_by_workflow(
    export_stats: pd.DataFrame, workflows: list[WorkflowTraits]
) -> dict[str, dict[str, int]]:
    """Members each workflow linked in the previous mapping that are not candidates, by reason (kept or departed).

    >>> from src.config import load_workflow_config
    >>> traits = [WorkflowTraits.from_config(load_workflow_config(n)) for n in ["product", "offer_cluster"]]
    >>> stats = pd.DataFrame({"link_method": ["offer_clustering", None], "reason": ["no_embedding", "new_not_entered"],
    ...                       "members": [5, 2]})
    >>> not_candidates_by_workflow(stats, traits)
    {'product': {}, 'offer_cluster': {'no_embedding': 5}}
    """
    by_method = {traits.link_method: traits.name for traits in workflows}
    left: dict[str, dict[str, int]] = {traits.name: {} for traits in workflows}
    for row in export_stats.itertuples(index=False):
        workflow = by_method.get(row.link_method)
        if workflow and row.reason != NEW_NOT_ENTERED:
            left[workflow][row.reason] = left[workflow].get(row.reason, 0) + int(
                row.members
            )
    return left


def _write_json(directory: Path, name: str, data) -> None:
    path = directory / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, default=str))


def _write_figure(directory: Path, name: str, figure) -> None:
    path = directory / name
    path.parent.mkdir(parents=True, exist_ok=True)
    # Plotly from its CDN: one small file per figure instead of the 4 MB library in each.
    figure.write_html(path, include_plotlyjs="cdn")


def report_workflow(
    *,
    fs: gcsfs.GCSFileSystem,
    out: Path,
    run_path: str,
    frame: pd.DataFrame,
    level: ReportLevel,
    traits: WorkflowTraits,
    not_candidates: dict[str, int],
) -> tuple[dict, dict[str, float]]:
    """Artifacts of one workflow under out/<workflow>/; returns its figure data and its metrics."""
    name = traits.name
    paths = WorkflowPaths(run_path=run_path, workflow=name)
    data: dict = {}
    metrics: dict[str, float] = {}

    data["funnel"] = {
        step: _footer_rows(fs, getattr(paths, step))
        for step in FUNNEL_STEPS
        if step != "retrieval" or traits.retrieves
    }
    _write_json(out, f"{name}/funnel.json", data["funnel"])
    metrics.update({f"{name}_{step}_rows": n for step, n in data["funnel"].items()})

    groups = classify_groups(frame, name, mergeable=traits.mergeable)
    data["bridge"] = bridge(frame, name, groups, not_candidates)
    _write_json(out, f"{name}/bridge.json", data["bridge"])
    for category, values in data["bridge"]["categories"].items():
        metrics[f"{name}_{level.groups}_{category}"] = values["groups"]
    for reason, members in data["bridge"]["left_the_pipeline"].items():
        metrics[f"{name}_{level.members}_left_{reason}"] = members
    for key in ("start", "kept", "end", "moved_inside"):
        metrics[f"{name}_{level.members}_{key}"] = data["bridge"][key]

    data["size_transitions"] = size_transitions(frame, name)
    _write_json(out, f"{name}/size_transitions.json", data["size_transitions"])
    largest_groups(frame, name, level.label_columns, level.group_column).to_csv(
        out / name / f"largest_{level.groups}.csv", index=False
    )

    if traits.retrieves:
        pairs = read_parquet_files_from_gcs_directory(
            paths.retrieval,
            columns=["item_id_candidate", "item_id_synchro", "_distance"],
        )
        data["retrieval"] = retrieval_stats(pairs, self_targets=traits.self_targets)
        _write_json(out, f"{name}/retrieval.json", data["retrieval"])
        del pairs
    if traits.matches_targets:
        name_column = level.label_columns[0]
        matches = read_parquet_files_from_gcs_directory(
            paths.matches,
            columns=[
                "item_id_candidate",
                "item_id_synchro",
                f"{name_column}_candidate",
                f"{name_column}_synchro",
                traits.score_column,
            ],
        )
        summary, sample = target_ties(matches, traits.score_column, name_column)
        _write_json(out, f"{name}/ties.json", summary)
        sample.to_csv(out / name / "ties.csv", index=False)
        metrics[f"{name}_tie_share"] = summary["tie_share"]
        del matches
    (out / name / f"{name}.yaml").write_text(
        (WORKFLOWS_PATH / f"{name}.yaml").read_text()
    )
    return data, metrics


def report_level(
    *,
    fs: gcsfs.GCSFileSystem,
    out: Path,
    run_path: str,
    level: ReportLevel,
    configs: list[WorkflowConfig],
    run_date: datetime.date,
) -> dict[str, float]:
    """Artifacts of one level under out/ (its workflows, then between them); returns its metrics."""
    workflows = [WorkflowTraits.from_config(config) for config in configs]
    names = [traits.name for traits in workflows]
    colors = figures.workflow_colors(names)

    candidates_path = run_folder(run_path, level.candidates_folder)
    available = _columns(fs, candidates_path)
    missing = [c for c in optional_columns(level) if c not in available]
    if missing:
        logger.warning(
            f"Level {level.name} candidates without {missing}: the artifacts that need them are skipped "
            "(previous link_method: the workflow comes from the id prefix)"
        )
    candidates = read_parquet_files_from_gcs_directory(
        candidates_path,
        columns=candidate_columns(level)
        + [c for c in optional_columns(level) if c in available],
    )
    links = {
        name: read_parquet_files_from_gcs_directory(
            WorkflowPaths(run_path=run_path, workflow=name).links,
            columns=[level.member_column, level.group_column],
        )
        for name in names
    }
    frame = build_frame(candidates, links, level, workflows)
    del candidates, links
    logger.info(f"Level {level.name}: report on {len(frame)} candidate {level.members}")
    export_stats = read_export_stats(fs, run_path, level)
    not_candidates = not_candidates_by_workflow(export_stats, workflows)

    metrics: dict[str, float] = {}
    data: dict[str, dict] = {}
    for traits in workflows:
        data[traits.name], workflow_metrics = report_workflow(
            fs=fs,
            out=out,
            run_path=run_path,
            frame=frame,
            level=level,
            traits=traits,
            not_candidates=not_candidates[traits.name],
        )
        metrics.update(workflow_metrics)

    flows = workflow_flows(frame, not_candidates)
    _write_json(out, "workflow_flows.json", flows)
    metrics.update(flow_metrics(frame, names, level.members))
    if IS_NEW_COLUMN in missing:
        del metrics[f"{level.members}_new"]
    new_not_entered = export_stats.loc[
        export_stats.reason == NEW_NOT_ENTERED, "members"
    ].sum()
    metrics[f"{level.members}_new_not_entered"] = int(new_not_entered)
    _write_json(out, "export_stats.json", export_stats.to_dict(orient="records"))

    def by_workflow(artifact: str) -> dict[str, dict]:
        return {name: d[artifact] for name, d in data.items() if artifact in d}

    _write_figure(
        out, "funnel.html", figures.funnel_figure(by_workflow("funnel"), colors)
    )
    _write_figure(
        out, "bridge.html", figures.bridge_figure(by_workflow("bridge"), level)
    )
    _write_figure(
        out,
        "size_transitions.html",
        figures.size_transitions_figure(by_workflow("size_transitions"), level),
    )
    _write_figure(
        out,
        "workflow_flows.html",
        figures.flows_figure(flows, names, colors, level),
    )
    if by_workflow("retrieval"):
        _write_figure(
            out,
            "retrieval.html",
            figures.retrieval_figure(by_workflow("retrieval"), colors),
        )
    # Without the previous linked_at, every link would look created today.
    if PREVIOUS_LINKED_AT_COLUMN not in missing:
        timeline = linked_at_timeline(frame, names, run_date)
        _write_json(out, "linked_at.json", timeline)
        _write_figure(
            out, "linked_at.html", figures.timeline_figure(timeline, colors, level)
        )
    return metrics


def run(*, run_path: str, workflows: list[str], run_date: datetime.date) -> None:
    """
    Build the run's observability report and log it to the DAG run's MLflow run.

    For each level of the run's workflows (item: offers in items; work: items in works), this function:
      1) Reads the level's candidates (their group and link_method in the previous mapping, is_new_offer,
         previous_linked_at) and every workflow's links: one row per candidate, its group before and after the run.
      2) Per workflow: funnel, group categories, bridge chart, size transitions, largest groups, and the
         retrieval stats and target ties of the workflows that have them.
      3) Between workflows: the alluvial of members, with the new ones and the ones that left the pipeline
         (export stats, written by the DAG), and the linked_at timeline.
      4) Writes the JSON data and the HTML figures under <run>/report/<level>, logs them as MLflow artifacts
         under report/<level>, and the counts as MLflow metrics.

    Args:
        run_path (str): The run folder, gs://<ml temp bucket>/linkage_item_<env>/linkage_<ts>.
        workflows (list[str]): The run's workflows, in LINKAGE_WORKFLOWS order.
        run_date (datetime.date): The run date, as build_mapping.sql uses it for linked_at.
    """
    fs = gcsfs.GCSFileSystem()
    by_level = levels_of([load_workflow_config(name) for name in workflows])
    metrics: dict[str, float] = {}
    with tempfile.TemporaryDirectory() as tmp:
        out = Path(tmp) / REPORT
        for level_name, configs in by_level.items():
            metrics.update(
                report_level(
                    fs=fs,
                    out=out / level_name,
                    run_path=run_path,
                    level=LEVELS[level_name],
                    configs=configs,
                    run_date=run_date,
                )
            )
        _write_json(out, "metrics.json", metrics)

        fs.put(str(out), run_folder(run_path, ""), recursive=True)
        logger.info(f"Report written to {run_folder(run_path, REPORT)}")
        with resume_run(run_path):
            mlflow.log_artifacts(str(out), artifact_path=REPORT)
            mlflow.log_metrics({name: float(value) for name, value in metrics.items()})
    logger.info(f"Report logged to MLflow: {len(metrics)} metrics")
