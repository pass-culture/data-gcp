---
title: Product Identifier
description: Description of the `ml_linkage__product_identifier` table.
---

{% docs description__ml_linkage__product_identifier %}

# Table: Product Identifier

The `ml_linkage__product_identifier` table lists the backend products that an offer can be linked to by
identifier, with one row per product. The item linkage (`link_items` DAG) joins it with
`ml_linkage__offer_identifier` on `ean13`, within the same subcategory, to give an offer the item
`product-<product_id>`.

A product is kept when:
- the backend accepts it: `gcuCompatibilityType = 'COMPATIBLE'`;
- its EAN, once stripped of every non-digit character, is a valid EAN-13 (check digit, macro `ean13_is_valid`);
- the EAN is outside the ranges that never identify a traded product (macro `is_product_ean_prefix`).

{% enddocs %}

## Table description

{% docs table__ml_linkage__product_identifier %}{% enddocs %}
