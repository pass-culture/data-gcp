# Item Linkage

Links offers to backend products and groups the other offers into items, so that offers selling the same work share
one `item_id`. It runs weekly in the Airflow DAG `link_items` (`orchestration/dags/jobs/ml/link_items.py`): BigQuery
tasks prepare the data and the identifier links, this job matches offers on a GCE VM, and a last BigQuery task writes
`ml_linkage_<env>.item_offer_mapping`.

[Detailed documentation is available on Notion](https://www.notion.so/passcultureapp/Items-Linkage-913d770e69b64f2880c98f51af447a65).
The full flow, from the inputs to the final `item_id`, is in [`docs/linkage_flow.md`](docs/linkage_flow.md), with one page per
domain in [`docs/domains/`](docs/domains/).

## Architecture

The job is split into four domains, each with its CLI and its business logic:

| Domain | README | What it does |
|---|---|---|
| **preprocessing** | [`src/preprocessing/README.md`](src/preprocessing/README.md) | Cleans offer texts, extracts edition / oeuvre, normalizes the embeddings, splits candidates between the two workflows. |
| **matching** | [`src/matching/README.md`](src/matching/README.md) | Indexes the items to match against, retrieves neighbors, links them on the oeuvre, clusters offers. |
| **evaluation** | [`src/evaluation/README.md`](src/evaluation/README.md) | Coverage of each workflow, and evaluation of the ML links against the identifier (EAN/ISBN) links. |
| **tracking** | — | Starts the MLflow run of a DAG run: name, tags and settings (`src/tracking/run_context.py`). |

```
item_linkage/
├── main.py              # entry point: main.py <domain> <command> ...
├── cli/                 # one thin file per domain: arguments and GCS / MLflow I/O only
│   ├── preprocessing.py
│   ├── matching.py
│   ├── evaluation.py
│   └── tracking.py
├── src/
│   ├── common/          # shared infra: constants, GCS I/O, MLflow connection
│   ├── preprocessing/
│   ├── matching/
│   ├── evaluation/
│   └── tracking/
├── streamlits/          # local analysis apps (dev dependency)
├── docs/
└── tests/               # one folder per domain, mirroring src/
```

The DAG calls every step through the entry point, `uv run python main.py <domain> <command>`. Once installed, the
same commands are available as `item-linkage <domain> <command>`.

## Commands

In the order the DAG runs them (paths are GCS folders of the run):

```bash
uv run python main.py tracking start-run --params '<DAG params as JSON>' --dag-run-id <run_id>
uv run python main.py preprocessing clean --input-path <raw>/data-*.parquet --output-path <clean> --batch-size 100000
uv run python main.py preprocessing split --linkage-type product --input-candidates-path <clean>/data-*.parquet \
    --output-candidates-path <ready> --input-sources-path <clean>/data-*.parquet --output-sources-path <ready> --batch-size 100000
uv run python main.py matching build-index --input-path <ready>/data-*.parquet --linkage-type product --batch-size 100000
uv run python main.py matching retrieve --batch-size 100000 --linkage-type product --input-path <ready>/data-*.parquet --output-path <retrieved>
uv run python main.py matching link --linkage-type product --input-sources-path <ready> --input-candidates-path <ready> \
    --linkage-candidates-path <retrieved> --output-path <linked> --unmatched-elements-path <unmatched>
uv run python main.py matching assign-clusters --input-path <linked> --output-path <linked_w_id>   # offer workflow only
uv run python main.py evaluation coverage --linkage-type product --input-candidates-path <ready> --linkage-path <linked>
uv run python main.py evaluation identifier-reference --identifier-links-path <identifier_links> ...
```

`uv run python main.py <domain> --help` lists the commands of a domain and their options.

## Dependencies

Every step runs on the same VM, so the job has a single set of dependencies. Tools used only locally (`pytest`,
`streamlit` for `streamlits/`) are in the `dev` dependency group.

## Testing

```bash
make test
```

Runs `PYTHONPATH=. uv run pytest tests`. Tests never call GCP or MLflow: both are mocked.

## Embedding Specification

| Property | Value |
|---|---|
| Source table | `passculture-data-<env>.ml_semantic_embedding_<env>.all_items_offer_names_128` (pre-truncated) |
| Model | embedding-gemma-300m |
| Original dimension | 768 |
| Used dimension | **128** (first 128 dims, Matryoshka truncated upstream in the dbt model `ml_semantic_embedding__all_items_offer_names_128` via `ARRAY_SLICE`) |
| Normalization | L2 (applied in `src/preprocessing/cleaning.py`) |
| LanceDB index | IVF_PQ, cosine distance, `Vector(128)` |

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
        prod0["matching build-index<br/>index product sources <br/> LanceDB IVF_PQ, cosine"]
        prod0 --> prod1["matching retrieve<br/>retrieve neighbors <br/> offer → nearest products"]
        prod1 --> prod2["matching link<br/>verify title <br/> Jaro-Winkler ≥ 0.90"]
        prod2 --> prod3["→ linked_product<br/>offer adopts the product's <br/> item_id_synchro"]
    end

    subgraph O [Offer workflow → item_cluster_*]
        direction TB
        off0["matching build-index<br/>index offers <br/> non-synchro+product leftovers"]
        off0 --> off1["matching retrieve<br/>retrieve neighbors <br/> offer ↔ offer"]
        off1 --> off2["matching link<br/>verify title <br/> Jaro-Winkler ≥ 0.95"]
        off2 --> off3["matching assign-clusters<br/>graph → connected components <br/> → item_cluster_o{min offer_id}"]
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

> \* Clusters are recomputed from scratch at every run, but their id is deterministic: `item_cluster_o<anchor>`, where the anchor is the smallest (oldest) offer_id in the cluster (see `assign_cluster_id` in `src/matching/clustering.py`). As a result:
> - when new offers join a cluster, the id is kept (new offers have higher offer_ids);
> - when two clusters merge, the older anchor's id wins;
> - when a cluster splits, the part that holds the anchor keeps the id and the other part gets its own;
> - the id changes only if the anchor offer leaves the cluster (e.g. it gets linked to a `product-*`, or is no longer a candidate).
>
> The `o` marker keeps these ids distinct from the legacy positional ids `item_cluster_<N>`, which were renumbered at every run.

### Thresholds & parameters

All in `src/matching/constants.py` (vector size in `src/common/constants.py`). The Jaro-Winkler gate is the one that actually decides a link.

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
| Direct output of `matching link`. | Post `matching assign-clusters` (graph). |
