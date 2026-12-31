# Item Linkage Workflow

This directory contains the job that links items (products and offers) using semantic vectors, orchestrated via Airflow and GCE.
Each linkage workflow is a config in [`configs/workflows/`](configs/workflows/) plus a list of steps run by the DAG.

## The flow — one preprocessing trunk, two linkage branches

```mermaid
flowchart TD
    ingest["1. Ingest sources <br/> & candidates"]
    ingest -->|export → GCS · start GCE| pre["2 · Preprocess <br/>normalize text; <br/>offer_name=oeuvre+edition<br/>embeddings 128-dim <br/> L2-normalized"]
    pre -->|split by subcategory & product presence| prod0
    pre --> off0

    subgraph P [Product workflow → product-*]
        direction TB
        prod0["select<br/>synchro subcategories"]
        prod0 --> prod1["retrieve<br/>LanceDB IVF_PQ, cosine <br/> offer → nearest products"]
        prod1 --> prod2["match<br/>verify title <br/> Jaro-Winkler on oeuvre"]
        prod2 --> prod3["assign_ids → linked_product<br/>offer adopts the product's <br/> item_id"]
    end

    subgraph O [Offer workflow → item_cluster_*]
        direction TB
        off0["select<br/>non-synchro + product leftovers"]
        off0 --> off1["retrieve<br/>index these offers <br/> offer ↔ offer"]
        off1 --> off2["match<br/>verify title <br/> stricter Jaro-Winkler"]
        off2 --> off3["cluster<br/>graph → connected components"]
        off3 --> off4["assign_ids → linked_offer_cluster<br/>item_cluster_o{min offer_id}"]
    end

    prod3 --> unify["3 · Unify→item_offer_mapping <br/> (build_mapping.sql)<br/>UNION of the linked_&lt;workflow&gt; <br/> tables, by priority"]
    off4 --> unify
    unify -->|consumed by dbt| down["4 · Downstream: offers adopt <br/>the item_id<br/>int_applicative__offer_item_id <br/> mrt_global__offer"]
    down -.->|⟲ feedback loop| ingest
```

## Documentation

| Page | Read it to |
|---|---|
| [Concepts](docs/concepts.md) | understand what an item is, the three `item_id` formats and the ids along the pipeline |
| [Pipeline overview](docs/pipeline/overview.md) | see every step, from the BigQuery inputs to the outputs |
| [Inputs](docs/pipeline/inputs.md) | know which offers are sources, candidates or preserved links |
| [Preprocessing](docs/pipeline/preprocessing.md) | know how text and vectors are cleaned |
| [Product workflow](docs/pipeline/workflows/product.md) | follow an offer linked to a backend product |
| [Offer workflow](docs/pipeline/workflows/offer_cluster.md) | follow an offer grouped into a cluster |
| [Mapping](docs/pipeline/mapping.md) | know how `item_offer_mapping` is built, with worked examples |
| [Downstream](docs/pipeline/downstream.md) | know how dbt sets the final `item_id` |
| [Operations](docs/operations.md) | run, rerun or recompute the DAG, and run a step by hand |
| [Limitations](docs/limitations.md) | know the known gaps |
| [Development](docs/development.md) | change the code |
| [Decisions](docs/design/decisions.md) | know why a rule is the way it is |
| [Implementation plan](docs/design/implementation_plan.md) | see the roadmap (in French) |
| [Linkage taxonomy](docs/design/linkage_taxonomy.md) | see what links an offer, and where EAN and works fit |
| [Observability](docs/design/observability.md) | see what each run should log to MLflow |
