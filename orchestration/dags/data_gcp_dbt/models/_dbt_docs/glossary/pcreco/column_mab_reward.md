{% docs column__mab_rank_position %}Zero-based position assigned to the item in the recommendation response.{% enddocs %}
{% docs column__mab_model_version %}Ranking model version recorded by the recommendation playlist sink.{% enddocs %}
{% docs column__mab_view_item %}One for an item with a matching Firebase ViewItem event. Items without that observation are excluded.{% enddocs %}
{% docs column__mab_consult_offer_timestamp %}Timestamp of a matching Firebase ConsultOffer event within 24 hours after the item was displayed.{% enddocs %}
{% docs column__mab_consult_offer %}True when a matching Firebase ConsultOffer event occurred within 24 hours after the item was displayed, false when no such event occurred, or NULL when the display timestamp is unavailable.{% enddocs %}
{% docs column__mab_diversification_score %}Count of the offer's six feature values (category, sub-category, format, venue, extra category and venue type) first observed in the user's ConsultOffer history available to dbt; NULL when the display timestamp is unavailable.{% enddocs %}
{% docs column__mab_reward %}Item-level reward: w_click plus w_div times diversification_score after a matching ConsultOffer; zero only after the 24-hour attribution window closes; otherwise NULL.{% enddocs %}
