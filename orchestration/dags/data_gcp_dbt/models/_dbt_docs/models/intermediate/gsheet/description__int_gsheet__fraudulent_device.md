---
title: Fraudulent Device
description: Description of the `int_gsheet__fraudulent_device` table.
---

{% docs description__int_gsheet__fraudulent_device %}

# Overview

This table lists the devices reported to or reviewed by the Fraud team, with their decision. It is sourced from a Google Sheet manually maintained by the Fraud team.

## Key Concepts

### Fraudulent Device
A listed device is suspected by default and flagged downstream. A type of fraud as reason confirms it. The reason `Pas de fraude` clears it: the device is no longer flagged, but keeps the status `cleared` so that it is not flagged again. Each row represents a device.

{% enddocs %}
