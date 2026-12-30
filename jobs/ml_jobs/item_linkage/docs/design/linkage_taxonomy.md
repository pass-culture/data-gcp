# Linkage taxonomy

A map of the ways an offer gets its group id: what exists today, where EAN could fit, and where works would fit.
Working document: the options in sections 5 to 7 are not decided.

## Id format reference

| Id | Level | Means | Set by | `link_method` | Stable because | Status |
|---|---|---|---|---|---|---|
| `product-<product_id>` | item | a backend product | declared (`offer_product_id`), EAN → product, or the `product` workflow | none (declared) · `identifier_*` (EAN) · `product` | the backend `product_id`; on a tie: previous `item_id`, then oldest product | built (EAN route: not yet) |
| `event-<event_series_id>` | item | an event series | backend + dbt | none (declared) | the backend id | built |
| `ean-<ean13>` | item | offers sharing an EAN with no single backend product | `ean` workflow | `ean_group` | the EAN itself | not built |
| `item_cluster_o<offer_id>` | item | offers grouped by similarity | `offer_cluster` workflow | `offer_cluster` | the anchor offer: kept while it stays in the cluster; today the smallest `offer_id`, from step 4 the best `completion_score` | built |
| `offer-<offer_id>` | item | an offer with no link | dbt fallback | none | the offer id | built |
| `book-work-<item_id>` | work | all editions of a book | `book_work` workflow | `book_work` | the anchor item, same rule as cluster anchors | not built |

Read an id from its prefix: it says which kind of item it is, not which evidence linked a given offer
(`link_method` does). Ids are compared as integers (`offer-9` < `offer-10`). An `item_id` never changes meaning:
works get their own id in `item_work_mapping`. The `link_method` values of EAN and works are proposals (`sheriff-data` names), not decided.

## 1. Hierarchy of entities

An offer belongs to one item; a book item belongs to at most one book work. Each level groups the level below it.
Arrow labels give the evidence that put the offer in its item. Dashed: not built yet.

```mermaid
flowchart BT
    subgraph OFFERS["offers"]
        direction LR
        O1["offer 1"]
        O2["offer 2"]
        O3["offer 3"]
        O4["offer 4"]
        O5["offer 5"]
        O6["offer 6"]
        O7["offer 7"]
        O8["offer 8"]
        O9["offer 9"]
        O10["offer 10"]
        O11["offer 11"]
    end
    subgraph ITEMS["level 1: items · item_offer_mapping · one edition"]
        direction LR
        I1["product-123<br/>backend product <b>with</b> an EAN"]
        I2["product-456<br/>backend product <b>without</b> an EAN"]
        I3["ean-9782070360024<br/>an EAN shared by offers,<br/>no backend product"]
        I4["item_cluster_o8<br/>no product, no EAN"]
        I5["offer-10<br/>alone"]
        I6["event-7<br/>event series"]
    end
    subgraph WORKS["level 2: works · item_work_mapping · all editions"]
        direction LR
        W1["book-work-…<br/>one novel"]
        W0["no work<br/>(not a book)"]
    end

    O1 -->|declared| I1
    O2 -->|EAN = product EAN| I1
    O3 -->|similarity| I1
    O4 -->|declared| I2
    O5 -->|similarity| I2
    O6 -->|same EAN| I3
    O7 -->|same EAN| I3
    O8 -->|similarity| I4
    O9 -->|similarity| I4
    O10 -->|no link| I5
    O11 -->|declared| I6

    I1 --> W1
    I2 --> W1
    I3 --> W1
    I4 --> W1
    I5 --> W1
    I6 -.- W0

    classDef planned stroke-dasharray: 5 5
    class I3,W1,W0,WORKS planned
    linkStyle 1,5,6,11,12,13,14,15 stroke-dasharray: 5 5
```

**Level 1, item:** offers that sell the same thing (same book edition, same CD). `item_id` means this today, for
recommendation, embeddings and analytics. An EAN identifies exactly this level: one code, one edition.

| Item | What it is | How an offer gets into it | Built today? |
|---|---|---|---|
| `product-*` **with an EAN** | a backend product whose EAN is known | declared (`offer_product_id`) · **EAN**: the offer's EAN equals the product's · similarity (`product` workflow) | declared and similarity: yes · EAN: no |
| `product-*` **without an EAN** | a backend product with no EAN (or an invalid one) | declared · similarity. Never by EAN | yes |
| `ean-*` | offers sharing an EAN that no backend product has (or that several products share, if the tie-break is not chosen) | same EAN | no |
| `item_cluster_o*` | offers with no product and no EAN link, matched to each other | similarity (`offer_cluster`). A cluster whose EAN anchors agree takes their item instead | yes (anchors: no) |
| `offer-*` | an offer with no link | none (fallback) | yes |
| `event-*` | an event series | declared | yes |

The prefix gives the kind of item, not the evidence: three offers of `product-123` above came by three different
evidences. `link_method` records the evidence of each offer.

**Level 2, work:** items that are the same work (all editions and formats of a novel). Every kind of book item
can belong to a work, whatever its prefix: above, two products, an EAN group, a cluster and an offer alone are five
editions or copies of one novel. A work is a new id in its own table, so `item_id` never changes meaning. Items that
are not books (events, CDs) have no work, until a work level exists for their category.

## 2. Methods by level

Each method builds one level: it puts an offer into an item, or an item into a work. Under a level, a method is
classified by its target (attach to a reference, or create a group) and its evidence. Dashed: not built yet.

```mermaid
flowchart TB
    subgraph L1["level 1: offer → item"]
        direction LR
        A1["attach to a reference"] --> A1D["declared"]
        A1 --> A1I["identifier"]
        A1 --> A1S["similarity"]
        A1D --> M1["backend product link<br/>product-&lt;id&gt;"]
        A1D --> M2["event series<br/>event-&lt;id&gt;"]
        A1I --> M3["EAN → product<br/>product-&lt;id&gt;"]
        A1S --> M4["product workflow<br/>product-&lt;id&gt;"]
        C1["create a group"] --> C1I["identifier"]
        C1 --> C1S["similarity"]
        C1I --> M5["EAN group<br/>ean-&lt;ean13&gt;"]
        C1S --> M6["offer_cluster workflow<br/>item_cluster_o&lt;offer_id&gt;"]
        M3 -. "anchor: the cluster takes this item" .-> M6
        M5 -. "anchor: the cluster takes this item" .-> M6
        N1["none"] --> M7["fallback<br/>offer-&lt;id&gt;"]
    end
    subgraph L2["level 2: item → work"]
        direction LR
        A2["attach to a reference"] --> M8["external work id<br/>(if a source exists)"]
        C2["create a group"] --> C2S["similarity"]
        C2S --> M9["book_work<br/>book-work-&lt;item&gt;"]
    end
    L1 ==>|"its items are the candidates of"| L2

    classDef planned stroke-dasharray: 5 5
    class L2,A2,C2,C2S,M3,M5,M8,M9 planned
```

- **Level 1** runs first and gives every offer an item. At this level, the evidence also sets the priority in the
  mapping: declared, then identifier (EAN), then similarity. The two dotted arrows are the cluster anchors: an ML
  cluster whose EAN offers all agree takes their item (`identifier_cluster`), which keeps EAN and similarity from
  splitting one edition into two items.
- **Level 2** runs after every level-1 method. Its candidates are the items, not the offers, and it never changes
  an `item_id`: it only adds the work an item belongs to.

## 3. Axes

Every linkage method is described by the same six axes.

| Axis | Values | Question it answers |
|---|---|---|
| **Level** | `item`, `work` | what is being grouped: offers into items, or items into works |
| **Target** | **attach**: to an existing reference · **create**: a new group | does the group exist before the run? |
| **Evidence** | **declared**: set by a person in the backend · **identifier**: exact shared code (EAN/ISBN) · **similarity**: embeddings + fuzzy title | why two things are the same |
| **Engine** | backend + dbt · BigQuery SQL (DAG) · VM job (`main.py`) | where it is computed |
| **Identity** | the id format, and what keeps it stable | which id the group gets, and when it changes |
| **Lifetime** | recomputed every run · preserved (carried over) · incremental (step 5) | is the link recomputed each run? |

Two rules hold across all methods:
- **priority:** when an offer has several links, the most reliable wins, in this order: declared, then identifier,
  then similarity;
- **attach before create:** a group is created only for what no reference accepts.

## 4. What exists today

| Method | Level | Target | Evidence | Engine | Id | Lifetime | Priority |
|---|---|---|---|---|---|---|---|
| backend product link (`offer_product_id`) | item | attach | declared | backend + dbt | `product-<product_id>` | live from the backend | first, in dbt `int_applicative__offer_item_id` |
| event series | item | attach | declared | backend + dbt | `event-<event_series_id>` | live from the backend | in dbt, before the mapping |
| preserved links | item | (keeps a previous link) | (that of the link) | BigQuery SQL | unchanged | carried over (`preserved_link_methods`) | 0 in `build_mapping.sql` |
| `product` workflow | item | attach | similarity | VM job | `product-<product_id>` | recomputed or preserved | 1 |
| `offer_cluster` workflow | item | create | similarity + graph | VM job | `item_cluster_o<anchor offer_id>` | recomputed (never preserved) | 2 |
| fallback | item | none | none | dbt | `offer-<offer_id>` | always | last |

The two job workflows cover two of the four cells of level 1:

|  | attach | create |
|---|---|---|
| **declared** | backend product, event series | — |
| **identifier** | **empty** (EAN to product) | **empty** (EAN group) |
| **similarity** | `product` | `offer_cluster` |

EAN fills the identifier row: it can attach (one backend product has this EAN), create (offers share an EAN that no
product has), or both. With EAN, the level 1 grid becomes:

|  | attach | create |
|---|---|---|
| **declared** | backend product, event series | — |
| **identifier** | **EAN → product** (`product-<id>`) | **EAN group** (`ean-<ean13>`) |
| **similarity** | `product` | `offer_cluster` (adopts the EAN item when its anchors agree) |

## 5. Where EAN could fit

| Option | Cells filled | Engine | Id | What changes | Trade-off |
|---|---|---|---|---|---|
| **A. `ean` workflow in SQL** (`engine: bigquery`) | identifier × attach **and** create | BigQuery SQL, links exported to `<run>/ean/links` | `product-<id>` or `ean-<ean13>` | a new engine in `LINKAGE_WORKFLOWS`, a `linked_ean` table merged like the others | exact join, cheap, no BigQuery in the job; needs the new engine in configs and DAG |
| **B. EAN as a matching feature of `product`** (`ean: {method: exact}`) | identifier × attach, only for pairs the ANN retrieves | VM job | `product-<id>` | one YAML line and an EAN column in preprocessing | smallest change, but retrieval is by title: a pair with the same EAN and a different title is never compared; no groups |
| **C. `ean_group` job workflow** (`retrieval.method: key_blocking`, `key: ean13`) | identifier × create (attach too if `targets: products`) | VM job | `ean-<ean13>` | key blocking in `src/retrieval/`, `group_by_key` in `src/clustering/` (plan step 4) | fits the plan as written; recomputes in Python a join that SQL does natively |
| **D. EAN as a declared link in dbt** (next to `offer_product_id`) | identifier × attach | dbt | `product-<id>` | `int_applicative__offer_item_id` only | outside the linkage: no shadow mode, no metrics, no `link_method` |

### A. `ean` workflow in SQL

```mermaid
flowchart TD
    DBT[("dbt: offer_identifier · product_identifier")] --> EAN["ean workflow (BigQuery)<br/>link_ean.sql: exact join on ean13"]
    EAN -->|"1 product in the subcategory"| P1["product-&lt;id&gt;"]
    EAN -->|"no product, or several"| G1["ean-&lt;ean13&gt;"]
    P1 --> LE[("sandbox.linked_ean<br/>+ &lt;run&gt;/ean/links")]
    G1 --> LE
    LE -. "identified offers skip it" .-> PW["product workflow (VM)"]
    LE -. "identified offers as anchors" .-> OW["offer_cluster workflow (VM)"]
    LE --> MAP["build_mapping.sql<br/>ean 1 · product 2 · offer_cluster 3"]
    PW --> MAP
    OW --> MAP
```

### B. EAN as a matching feature of `product`

```mermaid
flowchart TD
    PRE["preprocess<br/>+ ean13 column"] --> RET["retrieve<br/>ANN on the title embedding"]
    RET -->|"only the pairs retrieved by title"| MAT["match<br/>oeuvre: jarowinkler<br/>+ ean13: exact"]
    MAT --> P["product-&lt;id&gt;"]
    RET -. "same EAN, different title:<br/>never retrieved, never compared" .-> MISS["missed"]
```

### C. `ean_group` job workflow

```mermaid
flowchart TD
    PW["product workflow"] -->|"unmatched"| SEL["select<br/>offers with an ean13"]
    SEL --> RET["retrieve<br/>key_blocking on ean13"]
    RET --> MAT["match<br/>ean13: exact"]
    MAT --> CL["cluster<br/>group_by_key"]
    CL --> AID["assign_ids<br/>ean-&lt;ean13&gt;"]
    AID --> LG[("sandbox.linked_ean_group")]
    AID -->|"unmatched"| OW["offer_cluster workflow"]
    LG --> MAP["build_mapping.sql<br/>product 1 · ean_group 2 · offer_cluster 3"]
```

### D. EAN as a declared link in dbt

```mermaid
flowchart TD
    OE[("offer ean / isbn")] --> DBT["dbt int_applicative__offer_item_id<br/>offer_product_id, then EAN = product EAN"]
    BP[("backend products")] --> DBT
    IOM[("item_offer_mapping<br/>(ML links)")] --> DBT
    DBT --> GO[("global_offer.item_id")]
    DBT -. "no link_method, no shadow mode,<br/>not seen by the linkage job" .-> NOTE["outside the linkage"]
```

### Cross-cutting: EAN as cluster anchors

```mermaid
flowchart TD
    A1["offer with EAN<br/>→ product-7"] --- C(("ML cluster"))
    A2["offer with EAN<br/>→ product-7"] --- C
    N1["offer without EAN"] --- C
    N2["offer without EAN"] --- C
    C -->|"every anchor agrees"| R["the whole cluster takes product-7<br/>(identifier_cluster)"]
    C -.->|"anchors disagree"| K["keeps item_cluster_o&lt;…&gt;"]
```

Two choices apply to any option:
- **EAN as cluster anchors** (`sheriff-data`): identified offers stay in `offer_cluster`, and a cluster whose
  anchors all agree takes their item (`identifier_cluster`), so a work is not split between its copies with and
  without an EAN.
- **Priority against similarity:** EAN above `product`, so a changed `product-*` link must agree with the EAN; or
  below, so no existing link changes.

The candidate frame is option A, with anchors and EAN above `product` (see the step 4 reference of the
`item-linkage-plan` skill).

## 6. Level 1 flow with EAN (option A)

How the three level-1 workflows would share the offers once EAN exists. The EAN step's targets are only the backend
products that have an EAN: offers with an EAN and no product group with each other on that EAN. Offers with no EAN
go to the ML workflows.

| # | Workflow | Candidates | Targets | Result | Leftovers go to |
|---|---|---|---|---|---|
| 1 | `ean` (SQL, exact key) | offers with a **valid EAN** | backend products **with an EAN**, and the candidates themselves (offers grouped by EAN) | one product with this EAN in the subcategory → `product-<id>`; none (or several) → `ean-<ean13>` | none: every offer with an EAN gets an item here |
| 2 | `product` (ML) | offers **without an EAN link**, in the synchro subcategories | **all** backend products, with or without an EAN | best similar product → `product-<id>` | `offer_cluster` |
| 3 | `offer_cluster` (ML) | the leftovers of `product`, plus the other subcategories, **plus the offers of step 1 as anchors** | themselves | a cluster with no anchor → `item_cluster_o<…>`; a cluster whose anchors all agree → their item | `offer-<id>` (fallback) |

```mermaid
flowchart TD
    ALL["offers with no backend product<br/>(not in an event series)"] --> HAS{"valid EAN?"}
    HAS -->|yes| EAN["1. ean (SQL)"]
    EAN -->|"1 product with this EAN"| P["product-&lt;id&gt;"]
    EAN -->|"no product / several"| G["ean-&lt;ean13&gt;"]
    HAS -->|"no, synchro subcategory"| PW["2. product (ML)"]
    PW -->|match| P2["product-&lt;id&gt;"]
    PW -->|unmatched| OC["3. offer_cluster (ML)"]
    HAS -->|"no, other subcategory"| OC
    P -. anchor .-> OC
    G -. anchor .-> OC
    OC -->|"no anchor"| C["item_cluster_o&lt;…&gt;"]
    OC -->|"anchors agree"| AD["the anchors' item"]
    OC -->|"no match"| F["offer-&lt;id&gt;"]
```

Two rules keep the flow consistent:
1. **An offer with a valid EAN never gets a product by similarity.** If its EAN matches no product, the `product`
   workflow could still link it to a product with another EAN, which is another edition. So `ean-*` offers skip
   step 2.
2. **Offers linked in step 1 enter step 3 only as anchors.** Their own item is already set by step 1, which has the
   higher priority; they are there to pull in the copies without an EAN. A cluster whose anchors point to different
   items (two editions joined by title) adopts nothing: its offers without an EAN keep `item_cluster_o<…>`.

Still open:
- **An `ean-*` group of one offer** (an EAN no other offer shares): create it anyway, so that it is stable and later
  copies join it, or leave the offer to steps 2 and 3? `sheriff-data` creates it.
- **Several products share the EAN:** tie-break (previous `item_id`, then the oldest product), or an `ean-` group?
  The tie-break keeps links stable.
- **A product with the same EAN in another subcategory** (an ebook entered with the paper ISBN): an `ean-` group,
  as in `sheriff-data`, or a link anyway?

## 7. Where works would fit

Works add a second level with the same axes. Its candidates are level-1 items, not offers.

|  | attach | create |
|---|---|---|
| **declared** | (an external work id, e.g. from a bibliographic reference: later, if a source exists) | — |
| **identifier** | — | (ISBN identifies an edition, not a work: no work-level identifier from EAN) |
| **similarity** | (to existing works, step 5: `targets: existing_groups`) | **`book_work`**: same normalized author and close title, never across languages |

- **Engine and steps:** VM job, with the same steps (`retrieve`, `match`, `cluster`, `assign_ids`) applied to items.
  Blocking is by key (`retrieval.method: key_blocking`, normalized author), not ANN.
- **Id:** `book-work-<anchor item_id>`, with the same stability rule as cluster anchors.
- **Output:** `item_work_mapping`, built after every level-1 workflow, by a `build_mapping` per level.

**EAN helps works indirectly.** Each EAN-linked item is a clean edition, with reliable metadata (the backend product's
title and author). Better items in, better works out. The EAN itself never decides that two editions are one work.

## 8. Open questions

- EAN: option A, B, C or D; priority against `product`; tie-break or `ean-` group when several products share an EAN.
- New prefixes (`ean-`, `book-work-`) and `link_method` values: the invariants, `check_constraints` and the dbt
  description of `int_applicative__offer_item_id` must list them.
- Works: is there a declared or external work id to attach to before creating works?
