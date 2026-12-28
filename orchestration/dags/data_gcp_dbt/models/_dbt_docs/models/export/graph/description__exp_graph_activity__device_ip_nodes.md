---
title: Device and IP graph, nodes
description: Description of the `exp_graph_activity__device_ip_nodes` table.
---

{% docs description__exp_graph_activity__device_ip_nodes %}

The `exp_graph_activity__device_ip_nodes` model holds the users, devices and IP addresses of the graph, over the last 30 days of connection logs.
Only devices and IPs shared by at least 2 users are kept.
It feeds the internal graph explorer app (`data-apps`). It contains personal data: internal use only.

{% enddocs %}

## Table description

**Grain**: `node_id`.

{% docs table__exp_graph_activity__device_ip_nodes %}{% enddocs %}
