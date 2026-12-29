---
title: Finance Incident
description: Description of the `int_finance__incident` table.
---

{% docs description__int_finance__incident %}

The `int_finance__incident` table represents finance incidents, i.e. cases where the reimbursement of one or more bookings is incorrect. There is one row per incident.

## Data Model

Each incident concerns a venue (`venue_id`). The affected bookings and their corrected amounts are listed in `int_finance__booking_incident` (linked via `incident_id`).

## Business Context

An incident is either an overpayment or a commercial gesture. The `finance_incident_author_id` and `finance_incident_creation_date` columns indicate who created it and when.

When a finance incident is validated, finance events are created to account for the corresponding monetary movements (corrections).

{% enddocs %}

## Table description

{% docs table__int_finance__incident %}{% enddocs %}
