---
title: Recommendation MAB Reward
description: Description of the `mrt_reco__mab_reward` table.
---

{% docs description__mrt_reco__mab_reward %}

# Table: Recommendation MAB Reward

The `mrt_reco__mab_reward` candidate is disabled by default and is not yet a
training table. It joins timestamped views and mapped clicks within 24 hours of
the API decision, applies the seen-item and maturity gates, and computes
click-gated diversity reward. It retains fallback and incomplete rows separately.
Geography is temporarily omitted; current offer metadata is not proven to be
historically accurate. The staging sink, authentication marker, event coverage
and timestamps must be validated before any rows are used for training.

{% enddocs %}

## Table description

The candidate uses one click per call/item, `w_click=1` and `w_div=1` by
default, and mean novelty over the available category, subcategory, and venue
type dimensions in the preceding 90 days. Legacy views without per-item
timestamps do not satisfy the gate. Ambiguous click mappings and immature or
unseen items receive no reward. Training eligibility also requires explicit
authentication and both attribution and historical-metadata validation flags.

{% docs table__mrt_reco__mab_reward %}{% enddocs %}
