{% docs column__fraudulent_device_id %} Unique identifier of the device listed by the Fraud team. {% enddocs %}
{% docs column__fraudulent_device_tagged_date %} Date on which the device was reported. Taken from the Fraud team, or by default the first fraud-related suspension of an account linked to the device. Null when the date is not in the DD/MM/YYYY format. {% enddocs %}
{% docs column__fraudulent_device_reason %} Decision of the Fraud team, in French: a type of fraud, or `Pas de fraude` when the device is cleared. Null when the device is suspected but not reviewed yet. {% enddocs %}
{% docs column__fraudulent_device_comment %} Free-text comment of the Fraud team. {% enddocs %}
{% docs column__fraudulent_device_source %} Origin of the row: the former file of the Fraud team, or the suspension reasons (`action_history`) of the accounts linked to the device. {% enddocs %}
{% docs column__fraudulent_device_status %} Status derived from the reason: `suspected` (no reason yet, the default for a listed device), `confirmed` (a type of fraud) or `cleared` (`Pas de fraude`). {% enddocs %}
{% docs column__is_flagged_device %} True when the device is listed by the Fraud team, suspected or confirmed, and has not been cleared. {% enddocs %}
{% docs column__flag_status %} Status given by the Fraud team: `suspected` (listed, not reviewed yet), `confirmed` (fraud) or `cleared` (reviewed and not fraudulent, so not to be flagged again). Null when the node is not listed. {% enddocs %}
{% docs column__flag_reason %} Decision of the Fraud team, in French: a type of fraud, or `Pas de fraude` for a cleared device. Null when the device is only suspected, or when the node is not listed. {% enddocs %}
