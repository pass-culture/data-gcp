---
title: "Observatory block: bookings received by venues"
description: Description of the `exp_observatory__cultural_partner_booking` table.
---

{% docs description__exp_observatory__cultural_partner_booking %}
Block cultural_partner_booking: bookings received by the venues of the page
since EXPORT_START_DATE, individual (used) and collective; a total is null when
one of its months is under the statistical secret of businesses.

The base evaluates the secret at each territory level (a region can be secret
while none of its departments is, and the reverse), so a page reads the row of
its own level and never sums departments: FR the NAT row, a metropolitan region
its REG row, a department or an overseas region (one department) its DEP row,
COM the GROUP row.

Display layer of the observatory export: values as published on the site (shares
from 0 to 100 rounded as on screen, amounts in whole euros, public labels). The
raw values are in export_base.
{% enddocs %}

## Table description

{% docs table__exp_observatory__cultural_partner_booking %}{% enddocs %}
