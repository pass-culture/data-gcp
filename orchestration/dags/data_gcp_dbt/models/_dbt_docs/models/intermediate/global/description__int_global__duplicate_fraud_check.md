---
title: Duplicate Beneficiary Fraud Checks
description: Description of the `int_global__duplicate_fraud_check` table.
---

{% docs description__int_global__duplicate_fraud_check %}

This table contains beneficiary fraud checks whose reason codes include
`DUPLICATE_USER`, `DUPLICATE_ID_PIECE_NUMBER`, or `DUPLICATE_INE`. It retains
one row per matching source row and reports the first matching code in array
order in `duplicate_reasoncode`.

`event_date` is the fraud check creation date. The table uses an incremental
insert-overwrite strategy, and queries must filter on its `event_date` partition.

{% enddocs %}
