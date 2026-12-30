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
        subgraph PW["product workflow"]
            P1["select<br/>candidates and sources in synchro subcategories"]
            P2["retrieve<br/>LanceDB index of the sources · ANN: candidate → sources"]
            P3["match<br/>title similarity on oeuvre"]
            P4["assign_ids<br/>product tie-break → links"]
        end
        subgraph OW["offer_cluster workflow"]
            O1["select<br/>other subcategories + product unmatched"]
            O2["retrieve<br/>LanceDB index of these candidates · ANN: candidate → candidates"]
            O3["match<br/>title similarity on oeuvre"]
            O4["cluster<br/>connected components"]
            O5["assign_ids<br/>cluster ids → links"]
        end
        PP --> P1 --> P2 --> P3 --> P4
        P3 -- "unmatched candidates" --> O1
        PP --> O1 --> O2 --> O3 --> O4 --> O5
    end

    GCS --> PP
    P4 --> LP[("sandbox.linked_product")]
    O5 --> LO[("sandbox.linked_offer_cluster")]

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

5. **Linkage workflows** (one Airflow task group per entry of the DAG's `LINKAGE_WORKFLOWS`, in order; settings in
   `configs/workflows/<name>.yaml`)
   - `product` runs `select` → `retrieve` → `match` → `assign_ids` → `evaluate`
     ([Product workflow](workflows/product.md)).
   - `offer_cluster` adds `cluster` before `assign_ids` ([Offer workflow](workflows/offer_cluster.md)).
   - After `assign_ids`, the workflow's `links` are loaded into `sandbox.linked_<workflow>`, then scored with
     `evaluate`.

6. **Export Item Mapping**
   - Run `build_mapping.sql`: one row per offer (preserved links, then each `linked_<workflow>` by its priority in `LINKAGE_WORKFLOWS`), with `link_method`, `linked_at` and `has_product_tie`, written to `ml_linkage_<env>.item_offer_mapping`.

7. **Stop GCE Instance**

### The workflow outputs: `linked_<workflow>`

Each workflow writes the same output contract (`src/common/contract.py`) to `<run>/<workflow>/links/`, loaded into
`sandbox.linked_<workflow>` and rebuilt every run: one row per linked offer.

| Column | Content |
|---|---|
| `offer_id` | raw offer id (STRING, no prefix) |
| `item_id` | `product-<product_id>` (product) or `item_cluster_o<offer_id>` (offer_cluster) |
| `link_method` | from the workflow config: `product_linkage` or `offer_clustering` |
| `has_product_tie` | set by the product tie-break; always `false` for clusters |

## Outputs

| Output | Content | Consumer |
|---|---|---|
| `tmp.<ts>_preserved_links` | previous links kept by this run | candidates query, `build_mapping.sql` |
| `sandbox.linked_<workflow>` | the links of each workflow (`linked_product`, `linked_offer_cluster`) | `build_mapping.sql` |
| `ml_linkage.item_offer_mapping` | one row per linked offer: `offer_id`, `item_id`, `link_method`, `linked_at`, `has_product_tie` | dbt `int_applicative__offer_item_id`, then the next linkage run |
| `global_offer.item_id` | final item of every offer | recommendation, analytics, exports |
| MLflow `item_linkage_v2.0_<env>` | counts and evaluation of both workflows | data science |
