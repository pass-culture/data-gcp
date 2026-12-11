---
title: Observatory block: pupils
description: Description of the `exp_observatory__student_coverage` table.
---

{% docs description__exp_observatory__student_coverage %}
Block student_coverage: pupils who took part in a collective project in the
school year shown, and their share of the eligible pupils (ADAGE). The number of
eligible pupils is private: only the share leaves the table.

Display layer of the observatory export: values as published on the site (shares
from 0 to 100 rounded as on screen, amounts in whole euros, public labels). The
raw values are in export_base.

The pupil counts are FLOAT64 in exp_base__student_coverage (ADAGE sends text);
they are cast to INT64 here, so that the VIDOC parquet schema is unchanged.
{% enddocs %}
