---
title: Recommendation MAB Reward
description: Description of the `mrt_reco__mab_reward` table.
---

{% docs description__mrt_reco__mab_reward %}

# Table: Recommendation MAB Reward

The `mrt_reco__mab_reward` table contains recommendation items observed in the native app and their item-level click and diversification rewards.

{% enddocs %}

## Table description

This table joins recommendation playlist sink records with Firebase ViewItem and ConsultOffer events using `(reco_call_id, item_id)`. It includes only items with a ViewItem observation and uses the earliest available display timestamp for attribution. A missing click is assigned zero only after the complete 24-hour attribution window; records with no usable display timestamp remain NULL. Diversification counts first-seen offer feature values in the Firebase ConsultOffer history available for the previous 24 months. The global `w_click` and `w_div` vars both default to 1.

TBD: when multiple ConsultOffer events match one displayed item, the current staging model keeps the earliest event timestamp and maximum novelty score. Confirm this aggregation policy before treating repeated consultations as a finalized reward rule.

{% docs table__mrt_reco__mab_reward %}{% enddocs %}
