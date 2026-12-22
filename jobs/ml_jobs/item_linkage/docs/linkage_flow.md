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

This page is the overview. Each domain has its own page:

| Domain | Runs in | Page | Content |
|---|---|---|---|
| Inputs | BigQuery (DAG) | [inputs.md](domains/inputs.md) | sources, candidates, which offers are re-linked |
| Identifier linkage | dbt + BigQuery (DAG) | [identifier.md](domains/identifier.md) | identifier fields, EAN links, `off` / `shadow` / `live` |
| Preprocessing | VM, `main.py preprocessing` | [preprocessing.md](domains/preprocessing.md) | text cleaning, edition and `oeuvre`, vectors, split between workflows |
| Matching | VM, `main.py matching` | [matching.md](domains/matching.md) | product workflow, offer workflow, order of comparisons, ties, title rules |
| Mapping | BigQuery (DAG) + dbt | [mapping.md](domains/mapping.md) | one row per offer, priorities, preserved links, final `item_id` |
| Evaluation | VM, `main.py evaluation` | [evaluation.md](domains/evaluation.md) | coverage, evaluation against the identifier links, going `live` |
| Tracking | VM, `main.py tracking` + BigQuery | [tracking.md](domains/tracking.md) | MLflow run and params, metrics history in BigQuery |

Preprocessing, matching, evaluation and tracking are the domains of the Python job (`cli/<domain>.py`,
`src/<domain>/`, see the [job README](../README.md)). The other domains are SQL run by the DAG
(`orchestration/dags/dependencies/ml/linkage/sql/`) and dbt models.

---

## Linkage heuristics

Every link in the mapping records the heuristic that made it in `link_method`. There are five, plus the backend's own
link, which is not a heuristic of this flow:

| Priority | `link_method` | Applies to | Compares | Rule | Gives `item_id` | Runs when |
|---|---|---|---|---|---|---|
| — | (backend) | offers with `offer_product_id` | — | the backend attached the product | `product-<offer_product_id>` | always, in dbt |
| 1 | `identifier_field` | offers without a product whose `ean` or `isbn` field holds a valid code | EAN-13 | exactly one `COMPATIBLE` product of the same subcategory has that EAN | `product-<product_id>` | `live` (computed in `shadow`) |
| 2 | `identifier_description` | the same, when the fields give nothing and the description of a physical good holds exactly one valid code | EAN-13 | same as above | `product-<product_id>` | `live` (computed in `shadow`) |
| 3 | `ean_group` | offers with a valid code, from a field or the description, that no single product matches | EAN-13 | every offer with the same code | `ean-<ean13>` | `live` (computed in `shadow`) |
| 4 | `identifier_cluster` | offers without an identifier link clustered with identified offers | the cluster's identified offers | every identified offer of the cluster has the same identifier item | that item (`product-*` or `ean-*`) | `live` only |
| 6 | `product_linkage` | ML candidates of the synchro subcategories, identified offers excluded in `live` | cleaned title (`oeuvre`) | same subcategory and edition, names within cosine 0.1, Jaro-Winkler ≥ 0.90, best score; when several products share the best score, the mapping keeps the one whose `item_id` sorts last as text, an arbitrary pick | `product-<product_id>` | every run; preserved by default |
| 7 | `offer_clustering` | ML candidates of the other subcategories, those rejected by product linkage, and in `live` the identified offers as anchors | cleaned title (`oeuvre`) | same subcategory and edition, names within cosine 0.1, identical `oeuvre` in practice; connected components of ≥ 2 offers | `item_cluster_o<offer_id>` | every run |

Priority 5 is a carried-over row: a previous `product_linkage` link kept as is when `product_linkage` is in
`preserved_link_methods` (see [mapping.md](domains/mapping.md)).

How each one works:
- **`identifier_field`, `identifier_description`, `ean_group`:** [identifier.md](domains/identifier.md). The code
  comes from the `ean` field, then the `isbn` field (ISBN-13, or ISBN-10 converted to 978...), then the description
  for physical goods. A book's ISBN-13 is its EAN-13. No text is compared.
- **`product_linkage`:** [matching.md](domains/matching.md#3-product-workflow), after the cleaning of
  [preprocessing.md](domains/preprocessing.md). Only the title is compared, not the performer, the description or the
  EAN.
- **`offer_clustering`:** [matching.md](domains/matching.md#4-offer-workflow). Each candidate also matches itself, so
  only identical titles cluster.
- **Order of comparisons inside the ML heuristics, ties:** [matching.md](domains/matching.md#1-order-of-comparisons).
- **`identifier_cluster`:** [mapping.md](domains/mapping.md#identifier-clusters). It extends an identifier link
  to the copies of the same work that carry no identifier, through the offer workflow's exact-title clusters.
- **Priorities and final `item_id`:** [mapping.md](domains/mapping.md).

---

## Global flow

One run, top to bottom. Each box is a domain, with the tables it writes.

```mermaid
flowchart TD
    IN["<b>Inputs</b> (BigQuery)<br/>global_offer · offer-name embeddings · previous mapping"]

    ID["<b>Identifier linkage</b> (BigQuery)<br/>EAN/ISBN → product, else ean-&lt;ean13&gt;<br/>→ sandbox.linked_identifier"]
    CAND["<b>Candidates and sources</b> (BigQuery → GCS)<br/>sources: offers with a backend product<br/>candidates: offers without one, not preserved"]

    PRE["<b>Preprocessing</b> (VM)<br/>clean names → oeuvre, edition · normalize vectors"]
    PW["<b>Product workflow</b> (VM)<br/>candidates of the synchro subcategories vs products<br/>→ sandbox.linked_product"]
    OW["<b>Offer workflow</b> (VM)<br/>other candidates + product rejects vs each other<br/>→ sandbox.linked_offer"]

    MAP["<b>Mapping</b> (BigQuery)<br/>one link per offer, by priority<br/>→ ml_linkage.item_offer_mapping"]
    DBT["<b>dbt</b><br/>int_applicative__offer_item_id → global_offer.item_id"]

    IN --> ID
    IN --> CAND
    ID -- "live: identified offers flagged<br/>as anchors" --> CAND
    CAND --> PRE --> PW
    PW -- "rejected candidates" --> OW
    OW -- "live: clusters of anchors<br/>take their item" --> MAP
    PRE --> OW
    ID -- "live: links win" --> MAP
    PW --> MAP
    OW --> MAP
    MAP --> DBT
```

The two edges labelled `live` only apply when the DAG param `identifier_linkage` is `live`
(see [identifier.md](domains/identifier.md)); in `shadow` the identifier links are computed and only compared.
Evaluation and tracking run alongside the VM steps and after the mapping (see the DAG below). The loop closes through
dbt: the next run reads `global_offer.item_id` and the mapping written by this one.

In one sentence per step:
1. **Inputs:** sources are offers with a backend product, candidates are offers without one that this run re-links.
2. **Identifier linkage:** offers carrying a valid EAN/ISBN are linked to the product with that EAN, or grouped by EAN.
3. **Preprocessing:** names are cleaned into `oeuvre` and `edition`, vectors are normalized, candidates are split
   between the two ML workflows.
4. **Matching:** the product workflow links candidates to products, the offer workflow clusters the rest (see
   [Where each candidate goes](#where-each-candidate-goes)).
5. **Mapping:** one link per offer, by priority, written to `item_offer_mapping`; dbt turns it into `item_id`.
6. **Evaluation and tracking:** every run logs its settings and metrics to MLflow and appends mapping metrics to
   BigQuery.

### Where each candidate goes

Every offer without a backend product (outside event series) first goes through the identifier linkage, then the two
ML workflows run one after the other, the second one taking what the first one rejects:

```mermaid
flowchart TD
    O["Offer: no backend product, not an event"] --> ID{"Valid EAN/ISBN<br/>in a field or the description?"}
    ID -- yes --> IL["Identifier linkage<br/>product-&lt;product_id&gt; if exactly one product has the EAN,<br/>else ean-&lt;ean13&gt;"]
    IL --> M{"identifier_linkage"}
    M -- live --> LI["sandbox.linked_identifier<br/>wins in the mapping"]
    LI -- "anchor: skips the product workflow" --> OW
    M -- "shadow / off" --> C
    ID -- no --> C["ML candidate (cleaned)"]
    C --> S{"Synchro subcategory?<br/>LIVRE_PAPIER, CD, vinyl, SEANCE_CINE"}
    S -- yes --> PW["Product workflow<br/>compared with backend products"]
    S -- no --> OW["Offer workflow<br/>compared with the other offer-workflow candidates"]
    PW -- "linked to a product<br/>(ties included)" --> LP["sandbox.linked_product<br/>never enters the offer workflow"]
    PW -- "rejected: no product kept" --> OW
    OW -- "same oeuvre as ≥ 1 other candidate" --> LO["sandbox.linked_offer<br/>cluster item"]
    LO -- "live: its identified offers<br/>all have the same item" --> IC["identifier_cluster<br/>the cluster takes that item"]
    OW -- "no other candidate" --> N["no ML link<br/>item_id stays offer-&lt;offer_id&gt;"]
```

| Offer | Identifier linkage | Product workflow | Offer workflow |
|---|---|---|---|
| valid EAN/ISBN, `identifier_linkage = live` | **yes: linked** (`product-*` or `ean-*`) | no | yes, as an **anchor**: its cluster can take its item |
| valid EAN/ISBN, `shadow` (default) or `off` | computed in `shadow` (compared, not used), not in `off` | as any candidate below | as any candidate below |
| no identifier, outside the synchro subcategories (DVD, art supplies, instruments, shows...) | no | not run | yes |
| no identifier, synchro, linked to at least one product | no | yes: linked | no |
| no identifier, synchro, rejected by the product workflow | no | yes: no product kept | **yes**, as an "unmatched element" |

- **Identifier.** The EAN comes from the offer's `ean` field, then its `isbn` field (ISBN-13, or ISBN-10 converted),
  then, for physical goods only, a single EAN-13 found in its description. The link is an exact EAN match with a
  `COMPATIBLE` backend product of the same subcategory; without a single such product, the offers sharing the EAN
  form an `ean-<ean13>` item. Details in [identifier.md](domains/identifier.md).
- **Rejected by the product workflow.** No pair survives: no product retrieved within the distance bound with the
  same subcategory and edition, every title score below 0.90 (or an empty `oeuvre`), or every pair dropped by the
  edition guard. The rejected candidates are written by `matching link --linkage-type product` and passed to
  `preprocessing split --linkage-type offer` (`--unmatched-elements-path`). In the offer workflow they can only
  cluster with other candidates of that workflow, never with an offer linked to a product. Details in
  [matching.md](domains/matching.md).
- **Anchors (`live`).** An identified offer keeps its identifier link, but also joins the offer workflow. If every
  identified offer of its cluster has the same item, the cluster's other offers take that item (`identifier_cluster`),
  instead of forming a separate cluster item. Details in [mapping.md](domains/mapping.md#identifier-clusters).
- **ML ignores the EAN.** The product and offer workflows compare titles only, even for offers that carry an EAN
  (in `shadow` and `off`).

---

## `item_id` formats

| Format | Meaning | Set by |
|---|---|---|
| `product-<product_id>` | the offer belongs to a backend product's item | dbt: from the backend `offer_product_id`, or from the mapping (identifier or product matching) |
| `event-<event_series_id>` | the offer belongs to an event series | dbt |
| `ean-<ean13>` | the offer belongs to an EAN item: offers sharing an identifier that matches no usable backend product | `link_identifier.sql`, through the mapping |
| `item_cluster_o<offer_id>` | the offer belongs to a cluster of offers. `<offer_id>` is the smallest numeric offer id in the cluster | `matching assign-clusters`, through the mapping |
| `offer-<offer_id>` | the offer is not linked: it is its own item | dbt fallback |

The prefix gives the **target** of the link. The heuristic that made it is in `link_method`
(see [mapping.md](domains/mapping.md)): `product-*` can come from the backend, from an identifier or from product
matching.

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

## DAG `link_items`

```mermaid
flowchart LR
    S["start"] --> PT["prepare_linkage_tables"]
    PT --> LID["link_identifier"]
    LID --> IS["import_sources"]
    LID --> IC["import_candidates"]
    IS --> ES["export_sources_bq"]
    IC --> EC["export_candidates_bq"]
    IS --> EI["export_identifier_bq"]
    IC --> EI
    ES --> VM["gce_start_task → fetch_install_code"]
    EC --> VM
    EI --> VM
    VM --> RC["log_run_context"]
    RC --> PD["process_sources · process_candidates"]
    PD --> PW["product_workflow<br/>prepare → index → candidates → link → load → evaluate"]
    PW --> OW["offer_workflow<br/>prepare → index → candidates → link → assign ids → load → evaluate"]
    OW --> EV["evaluate_identifier_reference"]
    EV --> EM["export_item_mapping"]
    EM --> STOP["gce_stop_task"] --> E["end"]
    EM --> RM["record_linkage_metrics"] --> E
```

| Task(s) | Domain | Runs in |
|---|---|---|
| `prepare_linkage_tables` | mapping, tracking | BigQuery: creates the mapping table and its columns if missing, snapshots the previous mapping, creates `linkage_run_metrics` |
| `link_identifier` | identifier linkage | BigQuery → `sandbox_<env>.linked_identifier` (`WRITE_TRUNCATE`) |
| `import_sources`, `import_candidates` | inputs | BigQuery → `tmp_<env>` |
| `export_*_bq` | inputs, evaluation | BigQuery → GCS parquet (sources, candidates, identifier links) |
| `gce_start_task`, `fetch_install_code` | — | starts the VM, checks out the branch, `uv sync` |
| `log_run_context` | tracking | VM |
| `process_sources`, `process_candidates` | preprocessing | VM |
| `product_workflow`, `offer_workflow` | preprocessing, matching, evaluation | VM, then BigQuery loads to `sandbox_<env>` (`WRITE_TRUNCATE`) |
| `evaluate_identifier_reference` | evaluation | VM |
| `export_item_mapping` | mapping | BigQuery → `ml_linkage_<env>.item_offer_mapping` (`WRITE_TRUNCATE`) |
| `record_linkage_metrics` | tracking | BigQuery → appends to `ml_linkage_<env>.linkage_run_metrics` |
| `gce_stop_task` | — | stops the VM |

The VM is `linkage-item-<env>`. Every VM task runs `uv run python main.py <domain> <command>` in the job's
environment, reading and writing parquet under `gs://<ml temp bucket>/linkage_item_<env>/linkage_<ts>/`.

### Params

| Param | Default | Effect |
|---|---|---|
| `branch` | `production` in prod, `master` elsewhere | code checked out on the VM |
| `instance_type` | `n1-standard-2` dev · `n1-standard-8` stg · `n1-standard-32` prod | VM size |
| `instance_name` | `linkage-item-<env>` | VM name |
| `batch_size` | `100000` | rows per batch in the Python steps |
| `identifier_linkage` | `shadow` | `off`, `shadow` or `live`: what the run does with the identifier links (see [identifier.md](domains/identifier.md)) |
| `preserved_link_methods` | `["product_linkage"]` | heuristics whose links the run keeps instead of recomputing; accepted values: `product_linkage` (see [mapping.md](domains/mapping.md)) |

**Examples**
- `identifier_linkage=shadow` (default) computes the identifier links without using them.
- `identifier_linkage=live` makes the identifier the main product-linkage mechanism: those offers skip the product
  workflow, and their item spreads to the clusters they anchor.
- `preserved_link_methods=["product_linkage"]` (default) keeps the existing product-matching links and recomputes the
  clusters.
- `preserved_link_methods=[]` recomputes every link. Use it to re-run the product matching on every offer, for example
  after a change to the matching or to correct existing links.
- `preserved_link_methods=["offer_clustering"]` is rejected when the run is triggered.

---

## Outputs

| Output | Content | Consumer | Domain |
|---|---|---|---|
| `ml_linkage.offer_identifier`, `ml_linkage.product_identifier` (dbt) | offer and product identifiers | `link_identifier.sql` | identifier |
| `sandbox.linked_identifier` | offer → `product-*` / `ean-*` identifier links | mapping and candidates (`live`), evaluation, shadow comparison | identifier |
| `sandbox.linked_product` | offer → product pairs from the product workflow | `build_mapping.sql` | matching |
| `sandbox.linked_offer` | offer → cluster rows from the offer workflow | `build_mapping.sql` | matching |
| `ml_linkage.item_offer_mapping` | one row per linked offer: `offer_id`, `item_id`, `link_method`, `linked_at` | dbt `int_applicative__offer_item_id`, then the next linkage run | mapping |
| `global_offer.item_id` | final item of every offer | recommendation, analytics, exports | mapping |
| `ml_linkage.item_offer_mapping_previous` | the mapping before this run | `linkage_run_metrics.sql`, rollback | mapping |
| `ml_linkage.linkage_run_metrics` | per run: offers per `link_method`, preserved, changed, gained and lost offers, `ean-*` items | monitoring | tracking |
| MLflow `item_linkage_v2.0_<env>` | run settings, ML workflow metrics, evaluation against the identifier links, PDFs and CSVs | data science | evaluation, tracking |
