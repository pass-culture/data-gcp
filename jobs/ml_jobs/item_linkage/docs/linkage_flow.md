# Item linkage flow

Item linkage groups offers that sell the same work into one **item**, identified by `item_id`. An offer is linked in
one of three ways:
- **by identifier:** its EAN/ISBN is the EAN of an existing **backend product**, and the offer gets that product's
  item. If no product matches, offers sharing the same identifier form an **EAN item**;
- **by product matching (ML):** its title matches a backend product, and the offer gets that product's item;
- **by offer clustering (ML):** its title matches **other offers** with no product, and together they form a cluster
  item.

The flow runs weekly in the Airflow DAG `link_items`. It reads offers from BigQuery, computes the identifier links in
BigQuery, runs the ML matching job on a GCE VM, and writes `ml_linkage_<env>.item_offer_mapping`. dbt reads that table
to set `item_id` on every offer.

---

## Overview

```mermaid
flowchart TD
    subgraph BQ_IN["BigQuery inputs"]
        GO[("analytics.global_offer")]
        EMB[("ml_semantic_embedding.all_items_offer_names_128")]
        PREV[("ml_linkage.item_offer_mapping<br/>(previous run)")]
        OI[("ml_linkage.offer_identifier<br/>dbt")]
        PI[("ml_linkage.product_identifier<br/>dbt")]
    end

    PREP["prepare_linkage_tables<br/>create mapping table / columns if missing"]
    LID["link_identifier<br/>identifier → product, else ean-&lt;ean13&gt;"]
    SRC["import_sources<br/>sources: offers with a backend product"]
    CAND["import_candidates<br/>candidates: offers without a backend product"]

    PREP --> PREV
    GO --> LID
    OI --> LID
    PI --> LID
    LID --> LI[("sandbox.linked_identifier")]
    GO --> SRC
    EMB --> SRC
    GO --> CAND
    EMB --> CAND
    PREV --> CAND
    LI -. "live only: excluded" .-> CAND

    SRC --> GCS[("GCS parquet")]
    CAND --> GCS

    subgraph VM["GCE VM: Python job"]
        PP["preprocess.py<br/>clean text · edition / oeuvre · L2-normalized vectors"]
        subgraph PW["Product workflow"]
            P1["prepare_tables.py --linkage-type product<br/>candidates in synchro subcategories"]
            P2["build_semantic_space.py<br/>LanceDB index of the sources"]
            P3["linkage_candidates.py<br/>ANN: candidate → sources"]
            P4["link_items.py<br/>Jaro-Winkler(oeuvre) ≥ 0.90"]
        end
        subgraph OW["Offer workflow"]
            O1["prepare_tables.py --linkage-type offer<br/>other subcategories + product leftovers"]
            O2["build_semantic_space.py<br/>LanceDB index of these candidates"]
            O3["linkage_candidates.py<br/>ANN: candidate → candidates"]
            O4["link_items.py<br/>Jaro-Winkler(oeuvre) ≥ 0.95"]
            O5["assign_linked_ids.py<br/>connected components → cluster ids"]
        end
        PP --> P1 --> P2 --> P3 --> P4
        P4 -- "unmatched candidates" --> O1
        PP --> O1 --> O2 --> O3 --> O4 --> O5
    end

    GCS --> PP
    P4 --> LP[("sandbox.linked_product")]
    O5 --> LO[("sandbox.linked_offer")]

    LI -. "live only" .-> MAP
    LP --> MAP["build_mapping.sql<br/>one row per offer, by priority"]
    LO --> MAP
    PREV --> MAP
    MAP --> IOM[("ml_linkage.item_offer_mapping")]
    IOM --> DBT["dbt int_applicative__offer_item_id"]
    DBT --> GO
```

The arrow from dbt back to `global_offer` closes the loop: the next run starts from the `item_id` values that this run
produced. The dotted arrows only apply when the DAG param `identifier_linkage` is `live` (see
[Identifier linkage](#identifier-linkage)).

---

## Identifiers

### `item_id` formats

| Format | Meaning | Set by |
|---|---|---|
| `product-<product_id>` | the offer belongs to a backend product's item | dbt: from the backend `offer_product_id`, or from the mapping (identifier or product matching) |
| `event-<event_series_id>` | the offer belongs to an event series | dbt |
| `ean-<ean13>` | the offer belongs to an EAN item: offers sharing an identifier that matches no usable backend product | `link_identifier.sql`, through the mapping |
| `item_cluster_o<offer_id>` | the offer belongs to a cluster of offers. `<offer_id>` is the smallest numeric offer id in the cluster | `assign_linked_ids.py`, through the mapping |
| `offer-<offer_id>` | the offer is not linked: it is its own item | dbt fallback |

The prefix gives the **target** of the link. The heuristic that made it is in `link_method` (see
[Mapping](#mapping)): `product-*` can come from the backend, from an identifier or from product matching.

### Ids along the pipeline

| Table | Id columns | Format |
|---|---|---|
| `sandbox.linked_identifier` | `offer_id` → `item_id` | raw offer id (STRING, no prefix) → `product-<product_id>` or `ean-<ean13>` |
| `tmp.<ts>_input_sources_table` | `item_id` | `product-<product_id>` |
| `tmp.<ts>_input_candidates_data` | `item_id` | always `offer-<offer_id>` |
| `sandbox.linked_product` | `item_id_candidate` → `item_id_synchro` | `offer-<offer_id>` → `product-<product_id>` |
| `sandbox.linked_offer` | `item_id_candidate` → `new_item_id` | `offer-<offer_id>` → `item_cluster_o<offer_id>` |
| `ml_linkage.item_offer_mapping` | `offer_id`, `item_id` | raw offer id (STRING, no prefix), `product-*`, `ean-*` or `item_cluster_o*` |

---

## Inputs

### Identifiers (dbt, `models/machine_learning/linkage/`)

Both models are built daily by dbt, before the DAG runs.

**`ml_linkage__offer_identifier`** (`ml_linkage_<env>.offer_identifier`): one row per offer with no backend product
that carries an identifier, as an EAN-13 (`ean13`), with its `identifier_source`:
1. **`field`:** the offer's EAN when it is a valid EAN-13, otherwise its ISBN when it is a valid 13-digit code,
   otherwise its ISBN-10 converted to the 978 EAN-13 (from `int_applicative__offer_ean`);
2. **`description`:** only when the fields give nothing, and only for physical goods (`LIVRE_PAPIER`,
   `LIVRE_AUDIO_PHYSIQUE`, `SUPPORT_PHYSIQUE_MUSIQUE_CD`, `SUPPORT_PHYSIQUE_MUSIQUE_VINYLE`, `PARTITION`). Non-digit
   characters are separators, and the description must hold **exactly one** distinct valid 13-digit code.

**`ml_linkage__product_identifier`** (`ml_linkage_<env>.product_identifier`): one row per backend product with
`gcuCompatibilityType = 'COMPATIBLE'` and a valid EAN-13: `product_id`, `ean13`, `product_subcategory_id`.

Every code in both models passes the EAN-13 check digit (macro `ean13_is_valid`) and lies outside the ranges that
never identify a traded product (macro `is_product_ean_prefix`: `02`, `04`, `2`, `977`, `98`, `99`). The macros are
in `macros/function_utils/ean_identifier.sql`.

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
- its link in the previous mapping is **not preserved**: it has no `link_method` (never linked), or its `link_method`
  is not in the DAG param `preserved_link_methods`. With the default (`["product_linkage"]`), offers linked to a
  product by ML keep their link and are not candidates; clustered offers are candidates again;
- when `identifier_linkage` is `live`: it has **no identifier link** in `sandbox.linked_identifier`. Its item is
  decided by the identifier, so ML is not run on it.

Every candidate is sent as `offer-<offer_id>`, whatever its current `item_id`. The embedding is joined on the
offer's current `item_id`, and candidates without an embedding are dropped. The `booking_count` column (from
`global_booking`) is only used for evaluation.

---

## Identifier linkage

`link_identifier.sql` runs in BigQuery at the start of every run, before the imports, and writes
`sandbox.linked_identifier` (`offer_id`, `item_id`, `identifier`, `link_method`).

- **Scope:** offers of `global_offer` with no backend product and outside event series, that have a row in
  `offer_identifier`. Every such offer is recomputed at each run.
- **Product match:** the offer's `ean13` is the EAN-13 of exactly one product of `product_identifier` **in the same
  subcategory**. The offer gets `product-<product_id>`, with `link_method` `identifier_field` or
  `identifier_description` depending on where its identifier comes from.
- **No product match:** the offer gets `ean-<ean13>`, with `link_method` `ean_group`. Every offer carrying the same
  identifier gets the same item, whatever its subcategory. This covers three cases: no product has the EAN, the
  product is not `COMPATIBLE`, or the product is in another subcategory (for example an ebook entered with the paper
  ISBN). When a matching product appears later, the next run moves those offers to `product-<product_id>`.

The DAG param `identifier_linkage` sets what the rest of the run does with these links:

| `identifier_linkage` | `linked_identifier` | ML candidates | Mapping |
|---|---|---|---|
| `off` | written empty | unchanged | unchanged |
| `shadow` (default) | computed | unchanged | unchanged: the links can be compared with the ML links (see [Shadow comparison](#shadow-comparison)) |
| `live` | computed | offers with an identifier link are excluded | identifier links win over every other link |

Identifier methods are never preserved: switching from `live` back to `shadow` or `off` restores the ML links at the
next run.

---

## Preprocessing: `preprocess.py`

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

1. **Scope** (`prepare_tables.py`): candidates whose `offer_subcategory_id` is a synchro subcategory: `LIVRE_PAPIER`,
   `SUPPORT_PHYSIQUE_MUSIQUE_CD`, `SUPPORT_PHYSIQUE_MUSIQUE_VINYLE`, `SEANCE_CINE`.
2. **Index** (`build_semantic_space.py`): the sources go into a LanceDB IVF-PQ index (cosine distance, 16 sub-vectors;
   1,500 partitions in prod, 128 elsewhere).
3. **Retrieval** (`linkage_candidates.py`): for each candidate, the job looks for sources:
   - with the **same `edition`**: equal values, or both null;
   - with the **same `offer_subcategory_id`**;
   - at a **cosine distance ≤ 0.1** (`nprobes = 5`, `refine_factor = 10`, no cap on the number of neighbours).
4. **Matching** (`link_items.py`):
   - **Score:** each retrieved pair gets a Jaro-Winkler score on `oeuvre`. A pair is a match when the score is
     ≥ 0.90.
   - **Edition guard:** a pair whose two editions are both known and different is dropped.
   - **Best match:** for each candidate, only the pairs with its highest score are kept. A tie keeps several products.
5. **Outputs:**
   - the matches go to `sandbox.linked_product`;
   - candidates with no match are passed to the offer workflow as "unmatched elements";
   - `evaluate.py` logs counts and evaluation plots to MLflow (`item_linkage_v2.0_<env>`).

## Offer workflow

The offer workflow groups candidates that have no product into clusters.

1. **Scope** (`prepare_tables.py`): candidates **outside** the synchro subcategories, plus the candidates the product
   workflow did not match.
2. **Index:** these candidates themselves go into a LanceDB index.
3. **Retrieval:** each candidate is compared with the other candidates, using the same filters as the product
   workflow (edition, subcategory, cosine distance ≤ 0.1).
4. **Matching:** a pair matches when Jaro-Winkler on `oeuvre` is ≥ 0.95. The edition guard and the best-score rule
   apply as in the product workflow.
5. **Clustering** (`assign_linked_ids.py`):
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
| `item_id` | `product-<product_id>`, `ean-<ean13>` or `item_cluster_o<offer_id>` |
| `link_method` | the heuristic that made the link |
| `linked_at` | date of the run that made the link |

When an offer appears in more than one branch, the lowest `link_priority` wins. Remaining ties are broken on the
highest `item_id`.

| `link_priority` | Branch | `link_method` | `linked_at` |
|---|---|---|---|
| 1 | `sandbox.linked_identifier` (`live` only) | `identifier_field` | run date |
| 2 | `sandbox.linked_identifier` (`live` only) | `identifier_description` | run date |
| 3 | `sandbox.linked_identifier` (`live` only) | `ean_group` | run date |
| 4 | previous mapping rows whose `link_method` is in `preserved_link_methods` | unchanged | unchanged |
| 5 | `sandbox.linked_product` | `product_linkage` | run date |
| 6 | `sandbox.linked_offer` | `offer_clustering` | run date |

An identifier link therefore also replaces a preserved product-matching link. The table is fully rewritten at each run
(`WRITE_TRUNCATE`), and each run writes the complete set of links: new links, plus the links that were carried over.

### Recomputed links and carried-over links

The DAG param `preserved_link_methods` lists the heuristics whose links a run keeps instead of recomputing. The default
is `["product_linkage"]`: a product-matching link, once made, is kept from run to run, and clusters are recomputed at
every run. Pass `[]` to recompute the product-matching links as well.

- **Recomputed** (every method not in `preserved_link_methods`): their offers go back into the candidates pool as
  `offer-<offer_id>` and are matched again. If nothing about the offer or its match has changed, it gets the same
  `item_id` as before. The result is idempotent, and a link that is no longer valid can be corrected.
- **Preserved** (methods in `preserved_link_methods`): their offers are not candidates. Their previous row is copied
  unchanged, including `linked_at`. A preserved link is not re-checked, so a wrong link, or one whose offer was
  renamed, stays until a run with `preserved_link_methods=[]`. Run one after any change to the product matching, and
  from time to time.
- **Only `product_linkage` can be preserved.** The param accepts only the values in `PRESERVABLE_LINK_METHODS`
  (`link_items.py`), and Airflow rejects any other value when the run is triggered.
  - `offer_clustering` is deliberately not in that list: the offer workflow only compares candidates with each other,
    so offers left out of the pool could not take in new copies of the same work, and duplicate clusters would build
    up.
  - The identifier methods are not in it either: `link_identifier` recomputes them at every run.
  - Preserving `product_linkage` is safe, because new copies are still matched against the backend products.

```mermaid
flowchart TD
    A["Offer: no backend product, not an event"] --> I{"live and an identifier link<br/>in linked_identifier?"}
    I -- "yes: product match" --> RI1["product-&lt;product_id&gt;<br/>identifier_field / identifier_description"]
    I -- "yes: no product" --> RI2["ean-&lt;ean13&gt;<br/>ean_group"]
    I -- no --> K{"Previous link_method<br/>in preserved_link_methods?"}
    K -- yes --> R0["previous row kept<br/>same item_id, link_method, linked_at"]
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

The result reaches `global_offer.item_id`. The next run of the linkage DAG reads it from there. Links made by the
item linkage are never written to the backend: `offer_product_id` keeps reflecting the backend's own links only.

---

## DAG `link_items`

```mermaid
flowchart LR
    S["start"] --> PT["prepare_linkage_tables"]
    PT --> LID["link_identifier"]
    LID --> IS["import_sources"]
    LID --> IC["import_candidates"]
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
  adds the `link_method` / `linked_at` columns if they are missing, so the candidates query can read them on the
  first run.
- `link_identifier` runs `link_identifier.sql` and writes `sandbox_<env>.linked_identifier` (`WRITE_TRUNCATE`).
- `import_*` write to `tmp_<env>`.
- `load_linked_*` write to `sandbox_<env>` (`WRITE_TRUNCATE`).
- `export_item_mapping` writes to `ml_linkage_<env>` (`WRITE_TRUNCATE`).

**Everything else** runs on the VM `linkage-item-<env>`, reading and writing parquet under
`gs://<ml temp bucket>/linkage_item_<env>/linkage_<ts>/`.

### Params

| Param | Default | Effect |
|---|---|---|
| `branch` | `production` in prod, `master` elsewhere | code checked out on the VM |
| `instance_type` | `n1-standard-2` dev · `n1-standard-8` stg · `n1-standard-32` prod | VM size |
| `instance_name` | `linkage-item-<env>` | VM name |
| `batch_size` | `100000` | rows per batch in the Python steps |
| `identifier_linkage` | `shadow` | `off`, `shadow` or `live`: what the run does with the identifier links (see [Identifier linkage](#identifier-linkage)) |
| `preserved_link_methods` | `["product_linkage"]` | heuristics whose links the run keeps instead of recomputing; accepted values: `product_linkage` (see [Mapping](#mapping)) |

**Examples**
- `identifier_linkage=shadow` (default) computes the identifier links without using them.
- `identifier_linkage=live` makes the identifier the main product-linkage mechanism: those offers skip ML.
- `preserved_link_methods=["product_linkage"]` (default) keeps the existing product-matching links and recomputes the
  clusters.
- `preserved_link_methods=[]` recomputes every link. Use it to re-run the product matching on every offer, for example
  after a change to the matching or to correct existing links.
- `preserved_link_methods=["offer_clustering"]` is rejected when the run is triggered.

---

## Shadow comparison

In `shadow`, the mapping holds the ML links only. This query compares them with the identifier links of the same run:

```sql
with
    identifier as (
        select offer_id, item_id as identifier_item_id, link_method as identifier_method
        from `<project>.sandbox_<env>.linked_identifier`
    ),
    mapping as (
        select offer_id, item_id as mapping_item_id, link_method as mapping_method
        from `<project>.ml_linkage_<env>.item_offer_mapping`
    )
select
    identifier_method,
    coalesce(mapping_method, 'none') as mapping_method,
    count(*) as offers,
    countif(mapping_item_id = identifier_item_id) as same_item,
    countif(mapping_item_id != identifier_item_id) as different_item
from identifier
left join mapping using (offer_id)
group by identifier_method, mapping_method
order by identifier_method, mapping_method
```

How to read it:
- **`identifier_field` / `identifier_description` with `mapping_method = 'none'`:** product links that only the
  identifier finds. This is the gain of going `live`.
- **The same methods with `product_linkage`:** `same_item / offers` is the agreement rate between the identifier and
  the product matching. `different_item` rows are worth a sample review before going `live`.
- **The same methods with `offer_clustering`:** offers that ML put in a cluster and that the identifier links to a
  product.
- **`ean_group`:** offers that would move to an `ean-*` item.

---

## Outputs

| Output | Content | Consumer |
|---|---|---|
| `ml_linkage.offer_identifier`, `ml_linkage.product_identifier` (dbt) | offer and product identifiers | `link_identifier.sql` |
| `sandbox.linked_identifier` | offer → `product-*` / `ean-*` identifier links | `build_mapping.sql` and `linkage_item_candidates_data.sql` (`live`), shadow comparison |
| `sandbox.linked_product` | offer → product pairs from the product workflow | `build_mapping.sql` |
| `sandbox.linked_offer` | offer → cluster rows from the offer workflow | `build_mapping.sql` |
| `ml_linkage.item_offer_mapping` | one row per linked offer: `offer_id`, `item_id`, `link_method`, `linked_at` | dbt `int_applicative__offer_item_id`, then the next linkage run |
| `global_offer.item_id` | final item of every offer | recommendation, analytics, exports |
| MLflow `item_linkage_v2.0_<env>` | counts and evaluation of both ML workflows | data science |
