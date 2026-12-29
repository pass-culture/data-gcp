# Item linkage flow

Item linkage groups offers that sell the same work into one **item**, identified by `item_id`. An offer is linked in
one of two ways:
- to an existing **backend product**: the offer gets that product's item;
- to **other offers** with no product: together they form a cluster item.

The flow runs weekly in the Airflow DAG `link_items`. It reads offers from BigQuery, runs the matching job on a GCE VM,
and writes `ml_linkage_<env>.item_offer_mapping`. dbt reads that table to set `item_id` on every offer.

---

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

---

## Identifiers

### `item_id` formats

| Format | Meaning | Set by |
|---|---|---|
| `product-<product_id>` | the offer belongs to a backend product's item | dbt: from the backend `offer_product_id`, or from the mapping (product linkage) |
| `event-<event_series_id>` | the offer belongs to an event series | dbt |
| `item_cluster_o<offer_id>` | the offer belongs to a cluster of offers. `<offer_id>` is the smallest numeric offer id in the cluster | `assign_cluster_id` (`src/identity/ids.py`), through the mapping |
| `offer-<offer_id>` | the offer is not linked: it is its own item | dbt fallback |

The prefix gives the **target** of the link. The heuristic that made it is in `link_method` (see
[Mapping](#mapping)).

### Ids along the pipeline

| Table | Id columns | Format |
|---|---|---|
| `tmp.<ts>_input_sources_table` | `item_id` | `product-<product_id>` |
| `tmp.<ts>_input_candidates_data` | `item_id` | always `offer-<offer_id>` |
| `tmp.<ts>_preserved_links` | `offer_id`, `item_id` | same as `item_offer_mapping` |
| `sandbox.linked_product` | `item_id_candidate` → `item_id_synchro` | `offer-<offer_id>` → `product-<product_id>` |
| `sandbox.linked_offer` | `item_id_candidate` → `new_item_id` | `offer-<offer_id>` → `item_cluster_o<offer_id>` |
| `ml_linkage.item_offer_mapping` | `offer_id`, `item_id` | raw offer id (STRING, no prefix), `product-*` or `item_cluster_o*` |

---

## Inputs

### Sources (truth): `linkage_item_sources_data.sql`

- **Rows:** offers from `global_offer` with `offer_product_id is not null`, keeping one offer per `product-*` item (the
  one with the highest `performer` in sort order).
- **Embedding:** the item's offer-name embedding (128 dimensions), from `all_items_offer_names_128`. The inner join
  drops items that have no embedding.
- **Columns:** `item_id`, `embedding`, `offer_name`, `offer_description`, `performer`, `offer_subcategory_id`.

### Candidates: `linkage_item_candidates_data.sql`

An offer from `global_offer` is a candidate when all of these hold:
- it has **no backend product**: `offer_product_id is null`;
- it is **not in an event series**: `item_id not like 'event-%'`;
- it is **not in this run's preserved links** (`tmp.<ts>_preserved_links`, see below). With the default
  (`["product_linkage"]`), offers still validly linked to a product keep their link and are not candidates; clustered
  offers are candidates again.

Every candidate is sent as `offer-<offer_id>`, whatever its current `item_id`. The embedding is joined on the
offer's **current** `item_id`, and candidates without an embedding are dropped. An offer already linked therefore
starts its search from its current item's embedding (see [Limitations](#limitations)). That current `item_id` is also
sent as `previous_item_id`, for the product tie-break. The `booking_count` column (from `global_booking`) is only used
for evaluation.

### Preserved links: `linkage_preserved_links.sql`

The task `import_preserved_links` runs first and writes the links this run keeps to `tmp.<ts>_preserved_links`. A row
of the previous `item_offer_mapping` is kept when all of these hold:
- its `link_method` is in the DAG param `preserved_link_methods`;
- its offer is still in `global_offer`, with no backend product and not in an event series;
- its `item_id` is still a `product-*` item with a backend product in `global_offer`. This is **deliberately looser**
  than the product workflow's sources, which also need an embedding (`linkage_item_sources_data.sql`,
  `src/preprocessing/catalog.py`) and a synchro subcategory (`src/preprocessing/tables.py`). A preserved link must
  survive a lagging item embedding DAG: if it were dropped, its offer would be joined to that same missing embedding
  as a candidate, would leave the pool, and would lose its link for a run. Neither the offer's nor the product's subcategory is checked either;
- when the DAG param `recompute_product_ties` is true: it is not flagged `has_product_tie`.

Any other previous link is dropped, and its offer goes back into the candidates pool in the same run. When the offer
now has a backend product, it is not a candidate either, and dbt gives it its own product.

The candidates query and `build_mapping.sql` both read this table instead of checking the previous mapping on their
own. `global_offer` can be rebuilt by dbt during the hours a run takes, and two separate checks could leave an offer
neither a candidate nor carried over, so it would lose its link for one run.

---

## Preprocessing: `src/preprocessing/catalog.py`

This step runs on both sources and candidates.

**Text cleaning**
- **`offer_name`, `offer_description`, `performer`:** lowercased, trimmed, with punctuation and accents removed.
- **Missing `performer`:** becomes `unkn`.

**Edition and oeuvre**
- **`edition`:** a volume number extracted from the cleaned name, from patterns like `tome 5`, `t4`, `vol 2`,
  `episode 3` or `n 7`.
- **`oeuvre`:** the cleaned name with the edition patterns and any trailing number removed. Matching compares this
  field.

**Vectors**
- **Dropped:** rows whose embedding is all zeros.
- **Kept:** each embedding is checked to be 128-dimensional, then L2-normalized into `vector`.

---

## Product workflow

The product workflow links candidates to backend products.

1. **Scope** (`src/preprocessing/tables.py`): candidates whose `offer_subcategory_id` is a synchro subcategory:
   `LIVRE_PAPIER`, `SUPPORT_PHYSIQUE_MUSIQUE_CD`, `SUPPORT_PHYSIQUE_MUSIQUE_VINYLE`, `SEANCE_CINE`.
2. **Index** (`src/retrieval/index.py`): the sources go into a LanceDB IVF-PQ index (cosine distance, 16 sub-vectors;
   1,500 partitions in prod, 128 elsewhere).
3. **Retrieval** (`src/retrieval/candidates.py`): for each candidate, the job looks for sources:
   - with the **same `edition`**: equal values, or both null;
   - with the **same `offer_subcategory_id`**;
   - at a **cosine distance ≤ 0.1** (`nprobes = 5`, `refine_factor = 10`, no cap on the number of neighbours).
4. **Matching** (`src/matching/link.py`):
   - **Score:** each retrieved pair gets a Jaro-Winkler score on `oeuvre`. A pair is a match when the score is
     ≥ 0.90.
   - **Edition guard:** a pair whose two editions are both known and different is dropped.
   - **Best match:** for each candidate, only the pairs with its highest score are kept.
   - **Tie-break** (`resolve_product_ties`): a candidate matched to several products with the same score keeps one of
     them, and gets `has_product_tie = true`:
     1. its `previous_item_id`, if it is one of the tied products, so the link is stable from run to run;
     2. otherwise the **oldest product**: the smallest numeric product id (`product-99` before `product-100`), the
        same rule as the cluster anchors (`numeric_id_sort_key` in `src/identity/ids.py`).

     With `--recompute-product-ties` (DAG param `recompute_product_ties`), rule 1 is skipped.
5. **Outputs:**
   - one row per candidate goes to `sandbox.linked_product`, with `has_product_tie`;
   - candidates with no match are passed to the offer workflow as "unmatched elements";
   - `main.py evaluate` (`src/evaluation/evaluate.py`) logs counts and evaluation plots to MLflow
     (`item_linkage_v2.0_<env>`).

## Offer workflow

The offer workflow groups candidates that have no product into clusters.

1. **Scope** (`src/preprocessing/tables.py`): candidates **outside** the synchro subcategories, plus the candidates
   the product workflow did not match.
2. **Index:** these candidates themselves go into a LanceDB index.
3. **Retrieval:** each candidate is compared with the other candidates, using the same filters as the product
   workflow (edition, subcategory, cosine distance ≤ 0.1).
4. **Matching:** a pair matches when Jaro-Winkler on `oeuvre` is ≥ 0.95. The edition guard and the best-score rule
   apply as in the product workflow. There is no tie-break: every matched pair is an edge of the graph.
5. **Clustering** (`src/clustering/graph.py`, cluster ids from `src/identity/ids.py`):
   - **Graph:** the matched pairs are the edges of a graph, and each connected component becomes a cluster.
   - **Id:** a cluster's id is `item_cluster_o<offer_id>`, where `<offer_id>` is its smallest numeric offer id. The id
     stays the same while that offer is in the cluster: when newer offers join, the oldest offer is still the anchor;
     when clusters merge, the oldest anchor wins.
   - **Kept:** only components with at least 2 offers. Self-pairs are removed.
6. **Outputs:** one row per (offer, cluster) in `sandbox.linked_offer`, and evaluation results in MLflow.

---

## Mapping

`build_mapping.sql` writes `ml_linkage_<env>.item_offer_mapping` with **one row per offer**.

| Column | Content |
|---|---|
| `offer_id` | raw offer id (STRING, no prefix) |
| `item_id` | `product-<product_id>` or `item_cluster_o<offer_id>` |
| `link_method` | the heuristic that made the link |
| `linked_at` | date the offer was first linked to this `item_id` |
| `has_product_tie` | the offer was matched to several products with the same score: its `item_id` was picked by the tie-break |

Rows come from three branches. When an offer appears in more than one, the lowest `link_priority` wins. Priority 0 is
a safety net: preserved offers are not candidates, so in practice they never appear in this run's links.

Each branch has one row per offer: product ties are resolved by `resolve_product_ties` (`src/identity/ids.py`, see
[Product workflow](#product-workflow)), and an offer is in one cluster only. Tied offers carry `has_product_tie = true`,
so that a change to the tie-break rule can be applied to them only (see [Params](#params)).

| Branch | `link_method` | `link_priority` | `linked_at` | `has_product_tie` |
|---|---|---|---|---|
| `tmp.<ts>_preserved_links` | unchanged | 0 | unchanged | unchanged |
| `sandbox.linked_product` | `product_linkage` | 1 | previous `linked_at` if the `item_id` is unchanged, else run date | from `linked_product` (set by `match`) |
| `sandbox.linked_offer` | `offer_clustering` | 2 | previous `linked_at` if the `item_id` is unchanged, else run date | `false` |

The **run date** is the day the run is for, not the wall clock: `max(logical_date, data_interval_end)`. A scheduled
run's `logical_date` is the start of its interval (the previous Wednesday), so it gets `data_interval_end`; a manual
run gets `logical_date`, its trigger time. A retry or a cleared task writes the same date.

**Worked examples.** One offer, `offer_id = 42`, as it goes through `build_mapping.sql`. "Previous mapping" is
`item_offer_mapping` before this run overwrites it; the run date is 2026-12-23.

| # | Previous mapping | This run's rows for offer 42 | Mapping written | Why |
|---|---|---|---|---|
| 1 | none | `linked_product`: `product-7`, no tie | `product-7`, `product_linkage`, 2026-12-23, `false` | new link: run date |
| 2 | `product-7`, `product_linkage`, 2026-11-04, `false` | preserved: same row | `product-7`, `product_linkage`, 2026-11-04, `false` | priority 0, copied unchanged |
| 3 | `product-7`, 2026-11-04 (not preserved, e.g. `[]`) | `linked_product`: `product-7` | `product-7`, `product_linkage`, 2026-11-04, `false` | recomputed, same `item_id`: date kept |
| 4 | `product-7`, 2026-11-04 (not preserved) | `linked_product`: `product-9` | `product-9`, `product_linkage`, 2026-12-23, `false` | recomputed, new `item_id`: run date |
| 5 | `product-7`, 2026-11-04, `has_product_tie = true` (not preserved, e.g. `[]`) | `linked_product`: tie `product-7` / `product-5`, previous kept | `product-7`, `product_linkage`, 2026-11-04, `true` | tie-break keeps the previous `item_id`, so the date is kept |
| 6 | same as 5, run with `recompute_product_ties=true` | not preserved; tie resolved to the oldest | `product-5`, 2026-12-23, `true` | previous `item_id` ignored |
| 7 | `item_cluster_o40`, `offer_clustering`, 2026-10-07 | `linked_offer`: `item_cluster_o40` | `item_cluster_o40`, `offer_clustering`, 2026-10-07, `false` | clusters always recomputed; same anchor: date kept |
| 8 | `product-7` (not preserved) | none: unmatched, in no cluster | no row | dbt falls back to `offer-42` |
| 9 | legacy row: `product-7`, no `link_method`, no `linked_at` | `linked_product`: `product-7` | `product-7`, `product_linkage`, 2026-12-23, `false` | first run after deploy: nothing preserved, no date to keep |

The previous mapping is read before the table is overwritten, for `linked_at`. Rows written before
`linked_at` existed have no date: their first recompute sets the run date. They have no `has_product_tie` either, so
`recompute_product_ties` skips them until their first recompute.

The table is fully rewritten at each run (`WRITE_TRUNCATE`), and each run writes the complete set of links: new links,
plus the links that were carried over.

### Recomputed links and carried-over links

The DAG param `preserved_link_methods` lists the heuristics whose links a run keeps instead of recomputing. The default is
`["product_linkage"]`: a product link, once made, is kept from run to run, and clusters are recomputed at every run.
Pass `[]` to recompute the product links as well.

- **Recomputed** (every method not in `preserved_link_methods`): their offers go back into the candidates pool as
  `offer-<offer_id>` and are matched again. If nothing about the offer or its match has changed, it gets the same
  `item_id` as before. The result is idempotent, and a link that is no longer valid can be corrected.
- **Preserved** (methods in `preserved_link_methods`): their offers are not candidates. Their previous row is copied unchanged,
  including `linked_at`. A preserved link is dropped, and its offer relinked, when the offer or the product is no
  longer valid (see [Preserved links](#preserved-links-linkage_preserved_linkssql)). The match itself is not re-checked,
  so a wrong link, or one whose offer was renamed, stays until a run with `preserved_link_methods=[]`. Run one after
  any change to the product matching, and from time to time.
- **Only `product_linkage` can be preserved.** The param accepts only the values in `PRESERVABLE_LINK_METHODS`
  (DAG `orchestration/dags/jobs/ml/link_items.py`), and Airflow rejects any other value when the run is triggered.
  `offer_clustering` is deliberately not in that list: the offer workflow only compares candidates with each other, so offers left out of
  the pool could not take in new copies of the same work, and duplicate clusters would build up. Preserving
  `product_linkage` is safe, because new copies are still matched against the backend products.

```mermaid
flowchart TD
    A["Offer: no backend product, not an event"] --> K{"Previous link_method<br/>in preserved_link_methods?"}
    K -- "yes, offer and product still valid" --> R0["previous row kept<br/>same item_id, link_method, linked_at"]
    K -- "no / never linked" --> C["candidate as offer-&lt;offer_id&gt;"]
    C --> D{"Synchro subcategory and<br/>matched to a product?"}
    D -- yes --> R1["product-&lt;product_id&gt;<br/>product_linkage"]
    D -- no --> E{"In a cluster of ≥ 2 offers?"}
    E -- yes --> R2["item_cluster_o&lt;offer_id&gt;<br/>offer_clustering"]
    E -- no --> R3["no mapping row"]
```

---

## Final `item_id`: dbt `int_applicative__offer_item_id`

For each offer, the first rule that applies sets the `item_id`:

| # | Rule | `item_id` |
|---|---|---|
| 1 | the backend attached a product (`offer_product_id`) | `product-<offer_product_id>` |
| 2 | the offer is in an event series | `event-<event_series_id>` |
| 3 | the offer has a row in `item_offer_mapping` | the mapping's `item_id` |
| 4 | otherwise | `offer-<offer_id>` |

The result reaches `global_offer.item_id`. The next run of the linkage DAG reads it from there.

The mapping has one row per offer, so dbt reads the link as is. Before, an offer could have several mapping rows, and
the `qualify` in that model kept one of them arbitrarily, before its `max(item_id)`.

---

## Limitations

- **Recomputing with `[]` leans toward the current link.** A candidate's embedding is its current item's embedding (for
  an offer linked to `product-P`, the embedding of `product-P`), so the nearest-neighbour search finds the current
  product first. Only the Jaro-Winkler check on the oeuvre can undo a wrong link. There is no embedding per offer to
  use instead.
- **A cluster with no embedding yet loses its members for one run.** Embeddings are computed by the item embedding
  DAG. A member of an `item_cluster_*` that has no embedding row yet is dropped from the candidates pool, so it has no
  link in this run's mapping and goes back to `offer-<offer_id>`. It is a candidate again on the next run.
- **A product link that is not preserved can be lost the same way.** When a product link is recomputed
  (`preserved_link_methods=[]`, `recompute_product_ties=true`, or a product that is no longer a source), the candidate
  is joined to the embedding of its current `product-<product_id>`. If that product has no embedding row, the offer
  is dropped from the pool, has no link in this run's mapping and goes back to `offer-<offer_id>`. It is a candidate
  again on a later run, once its `offer-<offer_id>` item has an embedding.
- **Preserved links are not matched again.** Only the offer and the product are checked. A renamed offer keeps its
  product until a run with `preserved_link_methods=[]`.
- **Preserved links never move to a better product.** A new backend product that would match an offer better does
  not take it over while the link is preserved.

---

## DAG `link_items`

```mermaid
flowchart LR
    S["start"] --> PT["prepare_linkage_tables"]
    PT --> IP["import_preserved_links"]
    PT --> IS["import_sources"]
    IP --> IC["import_candidates"]
    IS --> ES["export_sources_bq"]
    IC --> EC["export_candidates_bq"]
    ES --> VM["gce_start_task → fetch_install_code"]
    EC --> VM
    VM --> PD["process_sources · process_candidates"]
    PD --> PW["product_workflow<br/>prepare → index → candidates → link → load → evaluate"]
    PW --> OW["offer_workflow<br/>prepare → index → candidates → link → assign ids → load → evaluate"]
    OW --> EM["export_item_mapping"]
    EM --> STOP["gce_stop_task"] --> E["end"]
```

**Tasks that run in BigQuery**
- `prepare_linkage_tables` runs `prepare_linkage_tables.sql`. It creates `item_offer_mapping` if it is missing and
  adds the `link_method` / `linked_at` / `has_product_tie` columns if they are missing, so the candidates query can read them on the
  first run.
- `import_preserved_links` writes this run's preserved links to `tmp_<env>`, before `import_candidates`.
  `import_candidates` and `export_item_mapping` both read that table. If it has expired, clearing either task alone
  fails: clear from `import_preserved_links` instead (or the whole run).
- `import_*` write to `tmp_<env>`.
- `load_linked_*` write to `sandbox_<env>` (`WRITE_TRUNCATE`).
- `export_item_mapping` writes to `ml_linkage_<env>` (`WRITE_TRUNCATE`).

**Everything else** runs on the VM `linkage-item-<env>`, reading and writing parquet under
`gs://<ml temp bucket>/linkage_item_<env>/linkage_<ts>/`. Each VM task runs `uv run python main.py <command>` from
`jobs/ml_jobs/item_linkage` (`main.py` → `cli/<command>.py` → `src/`):

| Command | Tasks | Code |
|---|---|---|
| `preprocess` | `process_sources`, `process_candidates` | `src/preprocessing/catalog.py` |
| `prepare-tables` | `prepare_offer_to_product_candidates`, `prepare_offer_to_offer_candidates` | `src/preprocessing/tables.py` |
| `retrieve build-index` | `build_product_linkage_vector`, `build_offer_linkage_vector` | `src/retrieval/index.py` |
| `retrieve candidates` | `get_product_linkage_candidates`, `get_offer_linkage_candidates` | `src/retrieval/candidates.py` |
| `match` | `link_products`, `link_offers` | `src/matching/link.py`, ties in `src/identity/ids.py` |
| `cluster` | `assign_linked_ids` | `src/clustering/graph.py`, cluster ids in `src/identity/ids.py` |
| `evaluate` | `evaluate_product_linkage`, `evaluate_offer_linkage` | `src/evaluation/evaluate.py` |

The DAG has `max_active_runs=1`: each run reads the mapping written by the previous one, and the sandbox tables
`linked_product` / `linked_offer` are shared, so a manual run waits for the scheduled one to finish.

### Params

| Param | Default | Effect |
|---|---|---|
| `branch` | `production` in prod, `master` elsewhere | code checked out on the VM |
| `instance_type` | `n1-standard-2` dev · `n1-standard-8` stg · `n1-standard-32` prod | VM size |
| `instance_name` | `linkage-item-<env>` | VM name |
| `batch_size` | `100000` | rows per batch in the Python steps |
| `preserved_link_methods` | `["product_linkage"]` | heuristics whose links the run keeps instead of recomputing; accepted values: `product_linkage` (see [Mapping](#mapping)) |
| `recompute_product_ties` | `false` | also recompute the preserved links flagged `has_product_tie`, and only those; ties keep the oldest product instead of the previous `item_id` |

**Examples**
- `preserved_link_methods=["product_linkage"]` (default) keeps the existing product links and recomputes the clusters.
- `preserved_link_methods=[]` recomputes every link. Use it to re-run the product linkage on every offer, for example after
  a change to the product matching or to correct existing links.
- `preserved_link_methods=["offer_clustering"]` is rejected when the run is triggered.
- `recompute_product_ties=true` relinks only the offers whose product was picked by the tie-break, and resolves every
  tie of the run with the oldest-product rule, ignoring the previous `item_id`. Use it after a change to that rule
  (`resolve_product_ties` in `src/identity/ids.py`), instead of recomputing every link with `[]`.

---

## Outputs

| Output | Content | Consumer |
|---|---|---|
| `tmp.<ts>_preserved_links` | previous links kept by this run | candidates query, `build_mapping.sql` |
| `sandbox.linked_product` | offer → product pairs from the product workflow | `build_mapping.sql` |
| `sandbox.linked_offer` | offer → cluster rows from the offer workflow | `build_mapping.sql` |
| `ml_linkage.item_offer_mapping` | one row per linked offer: `offer_id`, `item_id`, `link_method`, `linked_at`, `has_product_tie` | dbt `int_applicative__offer_item_id`, then the next linkage run |
| `global_offer.item_id` | final item of every offer | recommendation, analytics, exports |
| MLflow `item_linkage_v2.0_<env>` | counts and evaluation of both workflows | data science |
