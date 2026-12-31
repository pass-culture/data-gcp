# Observability

What each linkage run logs to MLflow, so that a run can be checked without opening GCS. Built by the `report` step
(`src/reporting/`, `src/workflows/report.py`).

Every artifact compares the job's **input** with its **output** within one run. Nothing is stored between runs:
- **input:** each candidate's `previous_item_id`, the mapping as the candidates export sees it;
- **output:** this run's `links`, of every workflow.

## 1. Principles

- **Counts are metrics, not params.** A param is an immutable string: it cannot be plotted across runs, and logging it
  twice fails ("Changing param values is not allowed"). Every count goes through `log_metric`.
- **One JSON per plot, then the figure.** The JSON holds the data the figure draws, so runs can be compared without
  redrawing.
- **Small artifacts only:** JSON, CSV of a few hundred rows, HTML or PNG. Full parquet stays on GCS; the run's tags
  point to its folder.
- **Stable names:** `report/<level>/<workflow>/<artifact>`, so the MLflow UI can compare runs.
- **Extensible without report code:** a workflow's report comes from its config (`WorkflowTraits.from_config`: id
  rule, steps, targets), so the `ean` workflow needs none. A level is a `ReportLevel` in `src/reporting/levels.py`
  (members, groups, contract and candidate columns, export stats folder): the `work` level of `book_work` adds one,
  with members = items and groups = works, and gets every artifact under `report/work/`. Metric names follow the
  level's nouns: `<W>_<groups>_<category>`, `<W>_<members>_start`, `<members>_changed_workflow`.
- **No per-item granularity in plots:** items are aggregated by category and by size bucket.

## 2. Common data

One row per candidate offer (`candidates_clean`):

| Column | Source | Meaning |
|---|---|---|
| `item_in` | `previous_item_id` | the offer's item before the run |
| `workflow_in` | `previous_link_method` (export) | the workflow whose `link_method` it is; no previous link → `unlinked`. Not the id prefix: the `ean` workflow creates `product-*` and `ean-*` ids. Exports without the column fall back to the prefix |
| `item_out` | `links` of every workflow, else `offer-<id>` | the offer's item after the run |
| `workflow_out` | the workflow that linked it, else `unlinked` | |
| `is_new` | `offer_creation_date` (export) > previous run date | a new offer, not an old unlinked one |

The offers of the previous mapping that are **not candidates** are invisible to the job. The DAG counts them in SQL
after the export (`linkage_export_stats.sql`) and writes `<run>/export_stats/` (NDJSON: `link_method`, `reason`,
`members`), by previous `link_method` × reason. `preserved` offers are **kept**: they stay in the mapping with the same
item, so they count in the bridge's start and end and flow from their workflow to itself. The other reasons
**left** the pipeline.

| Reason | Rule (previous mapping offer) |
|---|---|
| `deleted` | no longer in `global_offer` |
| `got_product` | `offer_product_id` is now set: a declared link, outside the linkage |
| `event` | its `item_id` is now `event-*` |
| `preserved` | in `tmp.<ts>_preserved_links`: carried over, not recomputed (kept, not a departure) |
| `no_embedding` | its current `item_id` has no row in `all_items_offer_names_128` |

The same query counts the **new offers that did not enter**: created since the previous run, eligible (no backend
product, not an event), but without an embedding yet. A new offer only enters once the item embedding DAG has run
on it, so without this count new offers look like they never arrive.

The previous run date is `max(linked_at)` of the previous mapping: no new param.

- An offer is linked by at most one workflow per run (`from_unmatched_of`, `exclude_subcategories_of`). The report
  step fails if an offer appears in two `links`.
- **Size buckets**, the same everywhere: `absent`, `1`, `2`, `3–4`, `5–9`, `10–19`, `20–49`, `50+`.
- Event series (`event-*`) are outside the linkage and outside these artifacts.

**Blind spots**, written in the footer of each plot:
- preserved, deleted, re-attached and embedding-less offers appear only as counts (`export_stats`), not per
  offer: a `product-*` item with preserved members is undercounted on the input side of the size matrix;
- without `offer_creation_date` in the export, new offers cannot be told apart from old unlinked ones.

## 3. Artifacts

| # | Artifact | Level | Question | Files |
|---|---|---|---|---|
Paths are under `report/<L>/`, `<L>` the level (`item` today). HTML figures are per level, with one panel per workflow.

| # | Artifact | Level | Question | Files |
|---|---|---|---|---|
| 0 | Funnel | per workflow | at which step do offers drop out? | `<W>/funnel.json`, `funnel.html`, metrics |
| 1 | Bridge chart | per workflow | how many offers did the workflow gain and lose, through which kind of item? | `<W>/bridge.json`, `bridge.html` |
| 2 | Size transition matrix | per workflow | do items keep their size; do large ones break up or swell? | `<W>/size_transitions.json`, `size_transitions.html` |
| 3 | Workflow alluvial | between workflows | which offers changed workflow? | `workflow_flows.{json,html}` |
| 4 | Largest items | per workflow | over-merging: is a 200-offer cluster legitimate? | `<W>/largest_<groups>.csv` |
| 5 | Ties | workflows linking to targets (`identity.id_from: target`) | are ties harmless (same title, several editions) or matching errors? | `<W>/ties.{json,csv}` |
| 6 | Retrieval stats | workflows with a `retrieve` step | does the ANN find neighbours; does it drift? Only-self share: `targets.type: self` only (always 0 for products) | `<W>/retrieval.json`, `retrieval.html` |
| 7 | Config | per workflow | which thresholds produced this run? | `<W>/<W>.yaml` |
| 8 | `linked_at` timeline | all workflows | how old are the links: are most of them recreated every run? | `linked_at.{json,html}` |

### 0. Funnel

Rows per step: `candidates` → `retrieval` pairs → `matches` → `links`, read from parquet footers. Pairs are also
given per candidate. Metrics: `<W>_<step>_rows`. No figure needed: MLflow plots the metrics across runs.

### Level 1 categories (artifacts 1 and 2)

For an item I of workflow W: in = candidates with `item_in = I`, out = candidates with `item_out = I`. Rules apply
in this order:

| Category | Rule | Applies to |
|---|---|---|
| `merged` | an output item whose members come from ≥ 2 input items of W | `offer_cluster` |
| `split` | an input item whose members go to ≥ 2 output items of W | `offer_cluster` |
| `renamed` | a new output id, most of whose members come from one input item (its anchor left) | `offer_cluster` |
| `created` | in = ∅, out ≠ ∅ | all |
| `died` | in ≠ ∅, out = ∅ | all |
| `constant` | in = out | all |
| `swapped` | same size, other members | all |
| `grew` / `shrank` | more / fewer members | all |

### 1. Bridge chart

- Bars: `start` (offers linked by W in the previous mapping), then `− left: <reason>` (from `export_stats`,
  `preserved` excepted), then `− died`, `− shrank`, `+ grew`, `+ created` (sum of \|out\| − \|in\| over the
  items of each category, so the bars add up exactly), then `end` (offers with `workflow_out = W`, plus the kept
  ones).
- Annotation: offers kept without recompute (`preserved`, in start and end), and offers that moved between two items
  of W (cancel out in the totals; ANN noise and tie-break). With the default `preserved_link_methods`, most product
  offers are kept: the bars show only what the run recomputed.
- Encoding: floating bars, green +, red −, grey totals; one per workflow, same y scale.
- Metrics: `<W>_items_<category>`, `<W>_offers_start`, `<W>_offers_kept`, `<W>_offers_end`, `<W>_offers_moved_inside`,
  `<W>_offers_left_<reason>`.

### 2. Size transition matrix

- Rows: input size bucket; columns: output size bucket; `absent` row = created, `absent` column = died.
- Pairing: an output item is paired with the input item it shares the most members with (same id first). Merges
  and splits count once, on their largest overlap; their totals go in the footer.
- Encoding: heatmap, colour = log(items), text = items; a second panel weighted by offers; one per workflow, same
  colour scale.

### 3. Workflow alluvial

- Left nodes: `workflow_in`, with `unlinked` split into `new offers` and `old unlinked`; right nodes:
  `workflow_out`, plus one `left: <reason>` node per departure reason. Kept offers are a band from W to W
  (same item, hover `kept, not recomputed`). Same order on both sides (`LINKAGE_WORKFLOWS`
  priority, then `unlinked`). Every offer of the previous mapping and every new offer is on the plot.
- Diagonal bands split into **same item** (solid) and **other item** (light); off-diagonal bands coloured by the
  left node. Bands under 0.1 % are grouped into `other`.
- Metrics: `offers_changed_workflow`, `offers_unlinked_by_run`, `offers_linked_by_run`, `offers_new`,
  `offers_new_not_entered`.

### 4–7. Tables and stats

- **Largest items:** the 50 largest output items per workflow: id, size, input category, 5 example titles.
- **Ties:** tie share, tied products per candidate (quantiles), 100 examples with the titles of both products.
- **Retrieval stats:** pairs per candidate (quantiles), `_distance` histogram, share of candidates whose only
  neighbour is themselves.
- **Config:** the YAML of each workflow, as run (the `git_sha` tag is already logged).

### 8. `linked_at` timeline

- Bars: links of this run's mapping per `linked_at` date, stacked by `link_method`.
- `linked_at` is set by `build_mapping.sql`, after the job. The job reproduces it: the previous `linked_at` is kept
  when `item_out = item_in`, the run date is used otherwise. That needs `linked_at` in the candidates export, next
  to `previous_item_id`.
- The bar of the run date is the share of links (re)created by this run; a stable linkage keeps it small.
- `linked_at` exists since #6127: older links all carry the date of their first run with it.

## 4. Where it runs

- A `report` step, `main.py report --run-path <run> --workflow <W>... --run-date <date>`, after the last
  workflow, next to `build_mapping` (`export_item_mapping`): it only reads GCS, so a failing report does not block the
  mapping. `run_report=false` skips it. It reads each level's candidates and every `links`, writes
  `<run>/report/`, then logs it to the run's MLflow run (`resume_run`).
- Cost: a few `groupby` on ~1.2 M rows, negligible next to the ANN.
- Figures: Plotly HTML (interactive), the library loaded from its CDN to keep each file small.
- Tests: each category on small synthetic tables, the order of the rules, bridge totals, one workflow per offer.

## 5. Later

- **Link age:** churn by age and a survival curve per `link_method`, from the same exported `linked_at` as the
  timeline (artifact 8).
- **History:** the same artifacts replayed over the GCS run folders, offline, for a multi-run view.
- **A/B between two runs** stays in the `item-linkage-mapping-check` skill: it compares two runs, not a run's input
  and output.
