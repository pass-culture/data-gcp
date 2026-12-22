# Identifier linkage

Part of the [item linkage flow](../linkage_flow.md). Links offers that carry a valid EAN/ISBN to the backend product
with that EAN, or groups them by EAN. It runs entirely in BigQuery: two dbt models build the identifiers, and the DAG
task `link_identifier` computes the links.

## 1. Identifiers (dbt, `models/machine_learning/linkage/`)

Both models are built daily by dbt, before the DAG runs.

### Offers: `ml_linkage__offer_identifier`

`ml_linkage_<env>.offer_identifier`: one row per offer with no backend product that carries an identifier, as an
EAN-13 (`ean13`), with its `identifier_source` (`field` or `description`).

**Identifier fields.** An offer has two structured fields that can hold a product code, both entered by the venue:

| Field | Backend source | Typical content |
|---|---|---|
| `ean` | the offer's `ean` column | EAN-13 of a CD, vinyl, DVD, art supply... |
| `isbn` | `extraData.isbn` of the offer | ISBN-13 or ISBN-10 of a book |

`int_applicative__offer_ean` cleans both (spaces, hyphens, tabs and letters removed) and keeps a value only if it is
exactly 10 or 13 digits. When the cleaned `ean` has 13 digits, it is also used as `isbn`.

**Order of precedence.** The first rule that gives a code wins:

| # | Source | Rule | `identifier_source` |
|---|---|---|---|
| 1 | `ean` field | 13 digits with a correct check digit | `field` |
| 2 | `isbn` field | 13 digits with a correct check digit | `field` |
| 3 | `isbn` field | ISBN-10 with a correct check digit, converted to `978` + 9 digits + recomputed check digit | `field` |
| 4 | description | only for physical goods (`LIVRE_PAPIER`, `LIVRE_AUDIO_PHYSIQUE`, `SUPPORT_PHYSIQUE_MUSIQUE_CD`, `SUPPORT_PHYSIQUE_MUSIQUE_VINYLE`, `PARTITION`): every non-digit character is a separator, and the description must hold **exactly one** distinct valid 13-digit code | `description` |

A field code in a range that never identifies a traded product (below) counts as no code: the description is then
read, if the offer is eligible.

### Products: `ml_linkage__product_identifier`

`ml_linkage_<env>.product_identifier`: one row per backend product with `gcuCompatibilityType = 'COMPATIBLE'` and a
valid EAN-13: `product_id`, `ean13`, `product_subcategory_id`.

### Validity

Every code in both models passes the EAN-13 check digit (macro `ean13_is_valid`) and lies outside the ranges that
never identify a traded product (macro `is_product_ean_prefix`: `02`, `04`, `2`, `977`, `98`, `99`). The macros are
in `macros/function_utils/ean_identifier.sql`.

### Cases left without an identifier

These offers get no identifier link, so they go through the ML matching like any offer without identifier. Volumes are
orders of magnitude on prod; "—" means not measured.

| Case | Offers | Why |
|---|---|---|
| Valid code in the description of an offer outside the 5 physical-goods subcategories | ~19k | the description is only read for the 5 physical-goods subcategories |
| · `SUPPORT_PHYSIQUE_FILM` | ~10k | |
| · `MATERIEL_ART_CREATIF` | ~8k | |
| · `ACHAT_INSTRUMENT` | ~1k | |
| · other subcategories (subscriptions, cards, VOD...) | ~150 | their numbers are rarely product codes |
| Several distinct valid codes in the description | — | the code cannot be chosen safely |
| Code written with separators in the description (`978-2-07-061275-8`) | — | non-digit characters split it into several numbers, so no 13-digit run is found |
| Field ISBN-10 with a wrong check digit, or field code in a non-product range | ~2k | the field gives nothing; the description is then read if the offer is eligible, which recovers a few of them |
| Field ISBN-10 ending in `X` (`207061275X`) | — | the cleaning removes letters, so the code is left with 9 digits and dropped |

`SUPPORT_PHYSIQUE_FILM`, `MATERIEL_ART_CREATIF` and `ACHAT_INSTRUMENT` carry real product codes (DVDs, art supplies,
instruments), but few of them are backend products. Reading their descriptions only to group offers sharing a code
into an `ean-<ean13>` item, never to link them to a product, is a possible extension.

`ml_linkage__offer_identifier` has a wider scope than the linkage: it also holds offers in event series and offers
that are not in `global_offer` (~200k offers on prod). `link_identifier.sql` only keeps offers of `global_offer`
with no backend product and outside event series, so counts of the dbt table are higher than the identifier links.

## 2. Links: `link_identifier.sql`

Runs in BigQuery at the start of every run, before the imports, and writes `sandbox.linked_identifier` (`offer_id`,
`item_id`, `identifier`, `link_method`).

- **Scope:** offers of `global_offer` with no backend product and outside event series, that have a row in
  `offer_identifier`. Every such offer is recomputed at each run.
- **Comparison:** exact equality of the offer's `ean13` with a product's `ean13`, restricted to `COMPATIBLE` products
  of `product_identifier` **in the same subcategory** as the offer. No text is compared.
- **Exactly one product:** the offer gets `product-<product_id>`, with `link_method` `identifier_field` or
  `identifier_description` according to its `identifier_source`.
- **No product, or several:** the offer gets `ean-<ean13>`, with `link_method` `ean_group`. Every offer carrying the
  same identifier gets the same item, whatever its subcategory. This covers four cases: no product has the EAN, the
  product is not `COMPATIBLE`, the product is in another subcategory (for example an ebook entered with the paper
  ISBN), or several products of the subcategory share the EAN (never picked arbitrarily). When a single matching
  product appears later, the next run moves those offers to `product-<product_id>`.
- **Ties:** none. An offer has one `ean13`, so it gets exactly one identifier link.
- **Source in `ean_group`:** both field and description codes can give `ean_group` (on prod, ~96% of them come from
  a field). The source is not kept in `link_method`, and offers with the same code share the item whatever their
  source; it is still in `offer_identifier.identifier_source`.

## 3. Modes: `identifier_linkage`

The DAG param `identifier_linkage` sets what the rest of the run does with these links:

| `identifier_linkage` | `linked_identifier` | ML candidates | Mapping |
|---|---|---|---|
| `off` | written empty, without reading the dbt tables | unchanged | unchanged |
| `shadow` (default) | computed | unchanged | unchanged: the links can be compared with the ML links (below) |
| `live` | computed | offers with an identifier link skip the product workflow and join the offer workflow as anchors | identifier links win over every other link; clusters whose anchors agree take their item (`identifier_cluster`, see [mapping.md](mapping.md)) |

Identifier methods are never preserved: switching from `live` back to `shadow` or `off` restores the ML links at the
next run.

## 4. Shadow comparison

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

The same links are the reference of the ML evaluation (see [evaluation.md](evaluation.md)).
