# Decisions

Short records of the rules that are easy to "fix" by mistake. Each one says why, and the alternative set aside.

## `offer_clustering` is not preservable

**Decision:** the DAG param `preserved_link_methods` accepts only `product_linkage`; `offer_clustering` is rejected
when the run is triggered. **Why:** clusters are recomputed from scratch each run, and preserved offers leave the candidates
pool: the pool could not take in new copies of the same work, and duplicate clusters would build up. **Set aside:**
preserving clusters, until the incremental mode (plan step 5) can add offers to an existing cluster.
Applies in: [Mapping](../pipeline/mapping.md), [Operations](../operations.md#params).

## Preserved links are checked more loosely than the sources

**Decision:** a preserved link is kept when its offer and its `product-*` item are still valid in `global_offer`,
without requiring an embedding or a synchro subcategory. **Why:** a lagging item embedding DAG would otherwise drop the
link, and the offer, joined to that same missing embedding, would leave the candidates too: it would lose its link for a
run. **Set aside:** the same checks as the sources. Applies in: [Inputs](../pipeline/inputs.md).

## Product tie-break: previous `item_id`, then the oldest product

**Decision:** an offer matched to several products with the same score keeps its previous `item_id` if it is one of
them, otherwise the smallest numeric product id, and is flagged `has_product_tie`. **Why:** links stay stable from run to
run, and the result does not depend on row order; the flag lets `recompute_product_ties` relink only these offers after
a rule change. **Set aside:** an arbitrary pick, which changed links between runs. Applies in:
[Product workflow](../pipeline/workflows/product.md), [Mapping](../pipeline/mapping.md).

## `linked_at` and the run date

**Decision:** `linked_at` is the date an offer was first linked to its current `item_id`, kept while the `item_id` is
unchanged. A new link gets the run date `max(logical_date, data_interval_end)`. **Why:** a scheduled run's
`logical_date` (and `ds`) is the start of its interval, a week early; a manual run's `data_interval_end` can be before
its trigger time. A retry writes the same date. **Set aside:** `ds`, and the wall clock. Applies in:
[Mapping](../pipeline/mapping.md).

## Candidate selection in the job, from the YAML (step 3)

**Decision:** a generic `select` step applies the `candidates` and `targets` sections of each workflow config on the
VM, with the same rules as the former `prepare-tables`. **Why:** it keeps the step 3 refactoring free of result changes
and of SQL changes. **Set aside:** one SQL query per workflow, as the plan proposes; it comes with the incremental mode
(step 5), where the DAG builds the delta in BigQuery.

## `--run-path` instead of `--input-path` / `--output-path` (step 3)

**Decision:** every workflow step takes `--workflow` and `--run-path`, and derives its folders from
`src/workflows/paths.py` (`<run>/<workflow>/<step>`). **Why:** the DAG and the job then share only the run folder and
three folder names (`sources_clean`, `candidates_clean`, `links`) instead of a path per argument and step. **Set aside:**
explicit input and output paths per step.

## `clustering.min_edges` counts matched pairs

**Decision:** a component is kept when it has at least `min_edges` matched pairs, self-pairs included (`2` for
`offer_cluster`), which is the former `counts > 1` rule. **Why:** step 3 changes no result. **Set aside:** counting
offers, which would change which clusters are kept.

## One MLflow run per DAG run, its id in the run folder

**Decision:** the `start_mlflow_run` task creates the MLflow run of a DAG run and keeps its id in
`<run>/mlflow_run_id.txt` on GCS; the steps resume it from there. The run is named `run_<run date>` and tagged with the
DAG run id. **Why:** the id used to sit in a file on the VM, and the run name held the calendar date: a rerun or a clear
whose inputs had changed, on a VM that still had the file, logged to the run of another DAG run, and MLflow refused to
change its params. The run folder holds the DAG run's `ts`, kept by retries and clears and never shared by two DAG
runs. **Set aside:** keying the run on `ds`, which two DAG runs can share (a scheduled run and a manual run triggered
on the same Wednesday), and a local file reset by a first step, which a VM recreated during the run would lose.
