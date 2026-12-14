---
title: Staging users with plausible dates of birth
description: Description of the `int_stg_synthetic__applicative_database_user` table.
---

{% docs description__int_stg_synthetic__applicative_database_user %}
Staging only. Copy of the raw `applicative_database_user` table where the
anonymised date of birth (2001-01-01) is replaced by a date consistent with the
credits of the user. On staging, every `source("raw", "applicative_database_user")`
reads this table (see `macros/stg_synthetic_data/source.sql`).
{% enddocs %}

## Rule

Deterministic, from the credit that fixes the age the most:

- GRANT_18: 18 on the day of the credit, plus 0 to 300 days;
- GRANT_17_18: 17 or 18, half and half until August 2025 (both ages entered), then 85 % at 17;
- GRANT_15_17: 15, plus 0 to 1,000 days;
- GRANT_FREE: 15, plus 0 to 1,800 days.

Only 80 % of the users get one, so that coverage stays near its real level; the
others keep the anonymised date. Staging figures are not real figures.
