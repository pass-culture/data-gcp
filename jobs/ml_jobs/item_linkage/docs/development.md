# Development

## Code layout

`main.py` dispatches to one typer command per step in `cli/`, which calls the step's entry point in `src/workflows/`.
Each entry point only composes the domain modules:

```mermaid
flowchart LR
    DAG["DAG task<br/>&lt;workflow&gt;.&lt;step&gt;"] --> MAIN["main.py &lt;step&gt;"]
    MAIN --> CLI["cli/&lt;step&gt;.py<br/>--workflow · --run-path"]
    CLI --> WF["src/workflows/&lt;step&gt;.py"]
    WF --> DOM["domain modules<br/>candidates · targets · retrieval · matching<br/>clustering · identity · evaluation · reporting"]
    YAML["configs/workflows/&lt;name&gt;.yaml"] -->|"src/config.py"| CLI
    PATHS["src/workflows/paths.py"] -->|"&lt;run&gt;/&lt;workflow&gt;/&lt;step&gt;"| CLI
```

`cli/workflow.py` loads the config and the paths from `--workflow` and `--run-path`, and passes both to the step. The
job only reads and writes GCS: the DAG exports the inputs from BigQuery and loads `<run>/<workflow>/links` into
`sandbox.linked_<workflow>`.

| Folder | Content |
|---|---|
| `configs/workflows/` | one YAML per workflow: what it selects, how it retrieves, matches, clusters and names |
| `src/config.py` | pydantic models of these YAMLs (`extra="forbid"`), `load_workflow_config` |
| `src/workflows/` | one module per step, and `paths.py`: the GCS layout of a run |
| `src/preprocessing/` | text cleaning and vectors (`preprocess`) |
| `src/candidates/`, `src/targets/` | selection of each set type (`offers`, `products`; `self` needs no module) |
| `src/retrieval/` | LanceDB index and ANN search |
| `src/matching/` | pair scoring (recordlinkage) and best match |
| `src/clustering/` | connected components |
| `src/identity/` | `item_id` formats, product tie-break, cluster anchors |
| `src/evaluation/` | evaluation metrics and plots |
| `src/reporting/` | the run report (`report`): `levels.py` (what the report knows of a level and a workflow), the frame, group lifecycle, stats, Plotly figures. See [Observability](design/observability.md) |
| `src/common/` | GCS and parquet I/O, MLflow, the output contract (`contract.py`) |
| `src/constants.py` | infra and shared formats only, never what a workflow does |

Conventions: absolute imports from the job root (`from src.x import ...`), `loguru`, no BigQuery access from the job
(the DAG exports and loads), and no `linkage_type`-style branch: a workflow difference goes in its YAML.

## Tests

From this folder:

```bash
uv sync --all-extras
PYTHONPATH=. uv run pytest tests
```

Tests never call GCP or MLflow. `tests/test_config.py` loads every YAML, checks its steps, and rejects invalid configs;
`tests/test_assign_linked_ids.py` keeps a reference of the clustering before the `cluster` / `assign_ids` split and
checks the new pipeline gives the same rows.

Before a PR, also run from the repo root `make ruff_check`, the orchestration tests if the DAG or its SQL changed, and
`pre-commit run --files <changed files>`.

## Adding a workflow

1. Add `configs/workflows/<name>.yaml`: `name`, `link_method`, `steps`, and the sections those steps need. Validation
   fails on an unknown key, on a step without its section, and on an unknown workflow in `exclude_subcategories_of` or
   `from_unmatched_of`.
2. Add an entry to `LINKAGE_WORKFLOWS` in `orchestration/dags/jobs/ml/link_items.py`, with the same `name` and `steps`
   and its `priority` in the mapping. `build_mapping.sql` reads `sandbox.linked_<name>` from it.
3. If the workflow needs a new behaviour (a set type, a retrieval or matching method), add it in the domain module and
   as a new value in `src/config.py`, with a test.
4. Add a page in `docs/pipeline/workflows/` and link it from the README.
