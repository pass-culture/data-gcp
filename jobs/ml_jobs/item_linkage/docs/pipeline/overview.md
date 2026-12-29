# Pipeline overview

## Overview

```mermaid
flowchart TD
    subgraph BQ_IN["BigQuery inputs"]
        GO[("analytics.global_offer")]
        EMB[("ml_semantic_embedding.all_items_offer_names_128")]
        PREV[("ml_linkage.item_offer_mapping<br/>(previous run)")]
    end

    PREP["prepare_linkage_tables<br/>create mapping table / columns if missing"]
    PL["import_preserved_links<br/>previous links kept by this run"]
    SRC["import_sources<br/>sources: offers with a backend product"]
    CAND["import_candidates<br/>candidates: offers without a backend product"]

    PREP --> PREV
    PREV --> PL
    GO --> PL
    PL --> PLT[("tmp.&lt;ts&gt;_preserved_links")]
    GO --> SRC
    EMB --> SRC
    GO --> CAND
    EMB --> CAND
    PLT --> CAND

    SRC --> GCS[("GCS parquet")]
    CAND --> GCS

    subgraph VM["GCE VM: Python job"]
        PP["preprocess<br/>clean text · edition / oeuvre · L2-normalized vectors"]
        subgraph PW["Product workflow"]
            P1["prepare-tables --linkage-type product<br/>candidates in synchro subcategories"]
            P2["retrieve build-index<br/>LanceDB index of the sources"]
            P3["retrieve candidates<br/>ANN: candidate → sources"]
            P4["match<br/>Jaro-Winkler(oeuvre) ≥ 0.90"]
        end
        subgraph OW["Offer workflow"]
            O1["prepare-tables --linkage-type offer<br/>other subcategories + product leftovers"]
            O2["retrieve build-index<br/>LanceDB index of these candidates"]
            O3["retrieve candidates<br/>ANN: candidate → candidates"]
            O4["match<br/>Jaro-Winkler(oeuvre) ≥ 0.95"]
            O5["cluster<br/>connected components → cluster ids"]
        end
        PP --> P1 --> P2 --> P3 --> P4
        P4 -- "unmatched candidates" --> O1
        PP --> O1 --> O2 --> O3 --> O4 --> O5
    end

    GCS --> PP
    P4 --> LP[("sandbox.linked_product")]
    O5 --> LO[("sandbox.linked_offer")]

    LP --> MAP["build_mapping.sql<br/>one row per offer"]
    LO --> MAP
    PLT --> MAP
    PREV -- "linked_at" --> MAP
    MAP --> IOM[("ml_linkage.item_offer_mapping")]
    IOM --> DBT["dbt int_applicative__offer_item_id"]
    DBT --> GO
```

The arrow from dbt back to `global_offer` closes the loop: the next run starts from the `item_id` values that this run
produced.

## Steps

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

5. **Linkage Workflow** (per `--linkage-type`; see the flow diagram in the [README](../../README.md) for the per-step sequence)
   - Both `product` and `offer` run `prepare-tables` → `retrieve build-index` → `retrieve candidates` → `match`.
   - `offer` additionally runs `cluster` (graph clustering into `item_cluster_*`).
   - Each result is loaded into BigQuery and scored with `evaluate`.

6. **Export Item Mapping**
   - Run `build_mapping.sql`: one row per offer (preserved links, then product links, then clusters), with `link_method`, `linked_at` and `has_product_tie`, written to `ml_linkage_<env>.item_offer_mapping`.

7. **Stop GCE Instance**

### The two BigQuery outputs — `linked_product` vs `linked_offer`

Both live in the sandbox dataset, rebuilt every run. They are *not* the same shape.

| `linked_product` | `linked_offer` |
|---|---|
| **Pairwise** — one row per matched pair to a real **"product-\*"** from the catalog. | **Flattened** — one row per offer → its cluster **"item_cluster_\*"** created by this job. |
| Direct output of `match`. | Post `cluster` (graph). |

## Outputs

| Output | Content | Consumer |
|---|---|---|
| `tmp.<ts>_preserved_links` | previous links kept by this run | candidates query, `build_mapping.sql` |
| `sandbox.linked_product` | offer → product pairs from the product workflow | `build_mapping.sql` |
| `sandbox.linked_offer` | offer → cluster rows from the offer workflow | `build_mapping.sql` |
| `ml_linkage.item_offer_mapping` | one row per linked offer: `offer_id`, `item_id`, `link_method`, `linked_at`, `has_product_tie` | dbt `int_applicative__offer_item_id`, then the next linkage run |
| `global_offer.item_id` | final item of every offer | recommendation, analytics, exports |
| MLflow `item_linkage_v2.0_<env>` | counts and evaluation of both workflows | data science |
