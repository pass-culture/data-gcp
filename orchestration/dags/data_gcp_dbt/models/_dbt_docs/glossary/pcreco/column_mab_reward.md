{% docs column__mab_rank_position %}Position assigned to the item in the recommendation sink. Its indexing convention has not been validated against the API decision contract.{% enddocs %}
{% docs column__mab_model_version %}Ranking model version recorded by the existing recommendation playlist sink; it is not evidence that the ADR-001 model_version contract is already present.{% enddocs %}
{% docs column__mab_view_item %}True when one or more matching Firebase ViewItem rows exist. This is attribution evidence only, not a finalized MAB observation label.{% enddocs %}
{% docs column__mab_consult_offer_timestamp %}The current evidence model preserves ConsultOffer timestamps in an array; it does not select one event or apply an attribution window.{% enddocs %}
{% docs column__mab_consult_offer %}True when one or more matching ConsultOffer rows map to the item. The agreed reward rule counts any qualifying event once per item; the evidence model preserves event multiplicity for audit.{% enddocs %}
{% docs column__mab_diversification_score %}Not computed. The diversity_gain formula and initial policy weights require product approval.{% enddocs %}
{% docs column__mab_reward %}Not currently published. The reward mart is disabled pending source-contract validation and reward-policy decisions.{% enddocs %}
