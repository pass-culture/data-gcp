# Item Linkage Workflow

This directory contains the code and scripts for linking items (products and offers) using semantic vectors, orchestrated via Airflow and GCE.

[Detailed documentation is available on Notion](https://www.notion.so/passcultureapp/Items-Linkage-913d770e69b64f2880c98f51af447a65).

The end-to-end flow (inputs, preserved links, mapping rules, DAG params and limitations) is described in
[docs/linkage_flow.md](docs/linkage_flow.md).

## Overview

The workflow is managed by the Airflow DAG `link_items.py`, which automates the following steps:

1. **Import Data**
   - SQL queries are run to import sources and candidates data into BigQuery temporary tables. SQL queries are in `data-gcp/orchestration/dags/dependencies/ml/linkage/sql`
   - Sources are canonical `product-*` item_ids imported from backend database AND that have offer_product_id not null.
   - Preserved links are the previous links kept by this run (DAG param `preserved_link_methods`, default `["product_linkage"]`), as long as their offer and product are still valid.
   - Candidates are all offers without a backend product, not in an event series, and not in this run's preserved links. Every candidate is sent as `offer-<offer_id>`.

2. **Export Data to GCS**
   - Data from BigQuery tables is exported as Parquet files to Google Cloud Storage.

3. **Start GCE Instance & Install Dependencies**
   - A GCE VM is started.
   - The codebase is fetched and Python dependencies are installed.

4. **Preprocess Data**
   - Run `main.py preprocess` to clean and batch sources and candidates data.

5. **Linkage Workflow** (per `--linkage-type`; see the flow diagram under [Mental Model](#mental-model) for the per-script sequence)
   - Both `product` and `offer` run `prepare-tables` → `build-semantic-space` → `linkage-candidates` → `link-items`.
   - `offer` additionally runs `assign-linked-ids` (graph clustering into `item_cluster_*`).
   - Each result is loaded into BigQuery and scored with `evaluate`.

6. **Export Item Mapping**
   - Run `build_mapping.sql`: one row per offer (preserved links, then product links, then clusters), with `link_method`, `linked_at` and `has_product_tie`, written to `ml_linkage_<env>.item_offer_mapping`.

7. **Stop GCE Instance**

## How to Run

The recommended way to run the workflow is via Airflow, which will handle all orchestration and dependencies.
To run a step manually, call `python main.py <command>` from this folder, in the order above and with the same
arguments as in the DAG. `python main.py` with no command lists the commands, and `python main.py <command> --help`
lists its options.

Code layout: `main.py` dispatches to one typer command per step in `cli/`, which calls the logic in `src/`
(`preprocessing/`, `retrieval/`, `matching/`, `clustering/`, `identity/`, `evaluation/`, `common/`, `constants.py`).

### Example Commands

- Preprocess data:
  ```bash
  python main.py preprocess --input-path <input_parquet> --output-path <output_dir> --batch-size 100000
  ```

- Prepare tables:
  ```bash
  python main.py prepare-tables --linkage-type product --input-candidates-path <candidates_parquet> --output-candidates-path <output_dir> --input-sources-path <sources_parquet> --output-sources-path <output_dir> --batch-size 100000
  ```

- Build semantic space:
  ```bash
  python main.py build-semantic-space --input-path <input_parquet> --linkage-type product --batch-size 100000
  ```

- Generate linkage candidates:
  ```bash
  python main.py linkage-candidates --batch-size 100000 --linkage-type product --input-path <input_parquet> --output-path <output_dir>
  ```

- Link items:
  ```bash
  python main.py link-items --linkage-type product --input-sources-path <sources_dir> --input-candidates-path <candidates_dir> --linkage-candidates-path <candidates_dir> --output-path <output_dir> --unmatched-elements-path <unmatched_dir>
  ```

- Assign linked IDs (for offers):
  ```bash
  python main.py assign-linked-ids --input-path <linked_offers_dir> --output-path <linked_w_id_dir>
  ```

- Evaluate linkage:
  ```bash
  python main.py evaluate --input-candidates-path <candidates_dir> --linkage-path <linked_dir> --linkage-type product
  ```

## Embedding Specification

| Property | Value |
|---|---|
| Source table | `passculture-data-<env>.ml_semantic_embedding_<env>.all_items_offer_names_128` (pre-truncated) |
| Model | embedding-gemma-300m |
| Original dimension | 768 |
| Used dimension | **128** (first 128 dims, Matryoshka truncated upstream in the dbt model `ml_semantic_embedding__all_items_offer_names_128` via `ARRAY_SLICE`) |
| Normalization | L2 (applied in `src/preprocessing/catalog.py`) |
| LanceDB index | IVF_PQ, cosine distance, `Vector(128)` |

## Notes

- All paths and parameters should match those defined in the DAG config.
- The workflow requires access to GCP resources (BigQuery, GCS, GCE).

## Mental Model

> **In one sentence:** for every catalog offer, find the ones that are really the *item* and give them one shared `item_id`, anchoring to a canonical product when one exists, otherwise minting a synthetic cluster.

The job collapses thousands of duplicate offers into shared "items".
It runs on GCE (n1-standard-32 in prod), is tracked in MLflow (`item_linkage_v2.0`), and produces `item_offer_mapping`.

### The flow — one preprocessing trunk, two linkage branches

```mermaid
flowchart TD
    ingest["1. Ingest sources <br/> & candidates"]
    ingest -->|export → GCS · start GCE| pre["2 · Preprocess <br/>normalize text; <br/>offer_name=oeuvre+edition<br/>embeddings 128-dim <br/> L2-normalized"]
    pre -->|split by subcategory & product presence| prod0
    pre --> off0

    subgraph P [Product workflow → product-*]
        direction TB
        prod0["build-semantic-space<br/>index product sources <br/> LanceDB IVF_PQ, cosine"]
        prod0 --> prod1["linkage-candidates<br/>retrieve neighbors <br/> offer → nearest products"]
        prod1 --> prod2["link-items<br/>verify title <br/> Jaro-Winkler ≥ 0.90"]
        prod2 --> prod3["→ linked_product<br/>offer adopts the product's <br/> item_id_synchro"]
    end

    subgraph O [Offer workflow → item_cluster_*]
        direction TB
        off0["build-semantic-space<br/>index offers <br/> non-synchro+product leftovers"]
        off0 --> off1["linkage-candidates<br/>retrieve neighbors <br/> offer ↔ offer"]
        off1 --> off2["link-items<br/>verify title <br/> Jaro-Winkler ≥ 0.95"]
        off2 --> off3["assign-linked-ids<br/>graph → connected components <br/> → item_cluster_o{min offer_id}"]
    end

    prod3 --> unify["3 · Unify→item_offer_mapping <br/> (build_mapping.sql)<br/>UNION of both tables <br/> normalized to  <br/>(item_id, offer_id)"]
    off3 --> unify
    unify -->|consumed by dbt| down["4 · Downstream: offers adopt <br/>the item_id<br/>int_applicative__offer_item_id <br/> mrt_global__offer"]
    down -.->|⟲ feedback loop| ingest
```

### The core idea — three moves: recall, then precision, then identity

1. **Recall with vector retrieval.** ANN search narrows the whole catalog to a few plausible neighbors, hard-filtered to the same `edition` + `subcategory`, and bounded by a cosine-distance ceiling (`SEMANTIC_RETRIEVAL_UPPER_BOUND`). It only shortlists.
2. **Precision with fuzzy string matching.** Jaro-Winkler on the cleaned title (`oeuvre`) decides the link. This is the real gate a neighbor is only linked if titles are near-identical (similarity at least 0.9).
3. **Assembling with graph clustering.** Pairwise links become graph edges; connected components give transitive groups a single shared id (offers only).

### The output vocabulary: every `item_id` is one of three things

Priority chain in `int_applicative__offer_item_id`: we prioritize linking an offer to a catalog product **"product-"** first (products are created in the backend). If we cannot find a predetermined **product-** then we try to create a cluster **item-cluster-"** containing multiple offers. these offers will have an item-id = "item_cluster_*" (in the v1 these cluster were named "link-"). If the previous two attempts failed, then the item-id is equal to the offer-id as a standalone offer **"offer-"**.

| item_id | When | Creation | Stable? |
|---|---|---|---|
| `product-*` | The offer is attached to a canonical catalog product. | imported from backend canonical products | **Yes** — canonical id |
| `item_cluster_*` | No product, but the ML job matched it to other offers. | Inferred — semantic + fuzzy + graph. | **Mostly** — keyed on the cluster's oldest offer * |
| `offer-*` | No product and no match — a singleton. | None — one offer, one item. | **Yes** — the offer id |

> \* Clusters are recomputed from scratch at every run, but their id is deterministic: `item_cluster_o<anchor>`, where the anchor is the smallest (oldest) offer_id in the cluster (see `assign_cluster_id` in `src/identity/ids.py`). As a result:
> - when new offers join a cluster, the id is kept (new offers have higher offer_ids);
> - when two clusters merge, the older anchor's id wins;
> - when a cluster splits, the part that holds the anchor keeps the id and the other part gets its own;
> - the id changes only if the anchor offer leaves the cluster (e.g. it gets linked to a `product-*`, or is no longer a candidate).
>
> The `o` marker keeps these ids distinct from the legacy positional ids `item_cluster_<N>`, which were renumbered at every run.

### Thresholds & parameters

All in `src/constants.py`. The Jaro-Winkler gate is the one that actually decides a link.

| Parameter | Value | Role |
|---|---|---|
| Jaro-Winkler on `oeuvre` | `0.90` product · `0.95` offer | The match gate. Title similarity must clear it. |
| `MATCHES_REQUIRED` | `1` | Features that must match — only `oeuvre` is compared, so one is enough. |
| `RETRIEVAL_FILTERS` | `edition`, `offer_subcategory_id` | Exact-match constraints during vector search. |
| `SEMANTIC_RETRIEVAL_UPPER_BOUND` | `0.1` | Cosine-distance ceiling on retrieved neighbors. All neighbors within this bound are returned (no fixed count cap). |
| Vector dimension (`MODEL_TYPE["n_dim"]`) | `128` | Pre-truncated upstream & L2-normalized (no reduction in this job). |
| `N_PROBES` / `REFINE_FACTOR` | `5` / `10` | ANN recall vs accuracy knobs. |
| Cluster keep rule | edges > 1 | Drops single-edge clusters (may also drop simple pairs). |

### The two BigQuery outputs — `linked_product` vs `linked_offer`

Both live in the sandbox dataset, rebuilt every run. They are *not* the same shape.

| `linked_product` | `linked_offer` |
|---|---|
| **Pairwise** — one row per matched pair to a real **"product-\*"** from the catalog. | **Flattened** — one row per offer → its cluster **"item_cluster_\*"** created by this job. |
| Direct output of `link-items`. | Post `assign-linked-ids` (graph). |
