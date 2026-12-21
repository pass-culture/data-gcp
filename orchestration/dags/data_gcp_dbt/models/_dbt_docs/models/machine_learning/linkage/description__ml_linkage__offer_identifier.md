---
title: Offer Identifier
description: Description of the `ml_linkage__offer_identifier` table.
---

{% docs description__ml_linkage__offer_identifier %}

# Table: Offer Identifier

The `ml_linkage__offer_identifier` table gives the product identifier (EAN-13) of the offers that have no backend
product (`offer_product_id` is null), with one row per offer that has one. The item linkage (`link_items` DAG)
joins it with `ml_linkage__product_identifier` on `ean13` to link the offer to a backend product, or groups the
offers sharing the same `ean13` when no product matches.

The identifier is taken from, in this order:
1. **The offer's identifier fields** (`identifier_source = 'field'`, from `int_applicative__offer_ean`): its EAN when
   it is a valid EAN-13, otherwise its ISBN when it is a valid 13-digit code, otherwise its ISBN-10 converted to the
   978 EAN-13.
2. **The description** (`identifier_source = 'description'`), only when the fields give nothing and only for
   physical goods (`LIVRE_PAPIER`, `LIVRE_AUDIO_PHYSIQUE`, `SUPPORT_PHYSIQUE_MUSIQUE_CD`,
   `SUPPORT_PHYSIQUE_MUSIQUE_VINYLE`, `PARTITION`). Non-digit characters are treated as separators, and the
   description must contain **exactly one** distinct valid 13-digit product code.

In both cases the code must pass the EAN-13 check digit (macro `ean13_is_valid`) and lie outside the ranges that
never identify a traded product (macro `is_product_ean_prefix`).

Offers left without an identifier:
- a valid code in the description of an offer outside the 5 physical-goods subcategories, for example
  `SUPPORT_PHYSIQUE_FILM`, `MATERIEL_ART_CREATIF` or `ACHAT_INSTRUMENT` (~19k offers on prod);
- a description holding several distinct valid codes;
- a code written with separators in the description (`978-2-07-061275-8`), since non-digit characters split it;
- an ISBN-10 with a wrong check digit, or a field code in a non-product range, when the description gives nothing.

The table covers every offer without a backend product, including offers in event series and offers that are not in
`mrt_global__offer`. The item linkage restricts it to its own scope.

{% enddocs %}

## Table description

{% docs table__ml_linkage__offer_identifier %}{% enddocs %}
