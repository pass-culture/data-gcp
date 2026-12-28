---
title: Device and IP graph, edges
description: Description of the `exp_graph_activity__device_ip_edges` table.
---

{% docs description__exp_graph_activity__device_ip_edges %}

The `exp_graph_activity__device_ip_edges` model holds the links between users and the devices or IP addresses they share, over the last 30 days of connection logs.
Only devices and IPs shared by at least 2 users are kept.
It feeds the internal graph explorer app (`data-apps`). It contains personal data: internal use only.

{% enddocs %}

## Table description

**Grain**: `source_id`, `target_id`.

{% docs table__exp_graph_activity__device_ip_edges %}{% enddocs %}
