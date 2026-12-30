---
title: Recommendation MAB Reward
description: Description of the `mrt_reco__mab_reward` table.
---

{% docs description__mrt_reco__mab_reward %}

# Table: Recommendation MAB Reward

The `mrt_reco__mab_reward` model is intentionally disabled and is not a training
table. The existing recommendation sink does not expose the complete ADR-001
decision record, and source timestamp coverage and reward-policy decisions have
not yet been validated. Do not enable this model until those blockers are
resolved and the cross-repository serving contract is agreed.

{% enddocs %}

## Table description

No reward table is currently published. The intermediate
`int_pcreco__mab_item_observation` model is evidence-only: it preserves matching
ViewItem and ConsultOffer multiplicity, retains null display timestamps as null,
and does not choose an event, apply a 24-hour label, or calculate diversity.

{% docs table__mrt_reco__mab_reward %}{% enddocs %}
