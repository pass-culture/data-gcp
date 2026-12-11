# Observatory site exports: metrics

Aggregated values of the exp_observatory__* tables, as published on the site:
shares from 0 to 100 rounded as on screen, amounts in whole euros.

{% docs column__observatory__avg_actual_amount_spent_at_expiration %}
Average amount spent, in euros (série « Dépensé »).
{% enddocs %}

{% docs column__observatory__avg_deposit_amount_at_expiration %}
Average amount granted over the whole pass Culture life, in euros (série « Octroyé »).
{% enddocs %}

{% docs column__observatory__coverage_rate %}
Coverage rate in %, one decimal; can exceed 100 in a department.
{% enddocs %}

{% docs column__observatory__item_share %}
Share of the row in the page, in % (integer, one decimal for formats).
{% enddocs %}

{% docs column__observatory__item_value %}
Count of the row.
{% enddocs %}

{% docs column__observatory__share_3plus_category_booked_beneficiaries %}
Share who booked in 3 categories or more, in % (integer).
{% enddocs %}

{% docs column__observatory__share_active_partners_collective %}
total_active_partners_collective over total_active_partners_global, in % (integer).
{% enddocs %}

{% docs column__observatory__share_active_partners_collective_only %}
total_active_partners_collective_only over total_active_partners_global, in % (integer).
{% enddocs %}

{% docs column__observatory__share_active_partners_dual_part %}
total_active_partners_dual_part over total_active_partners_global, in % (integer).
{% enddocs %}

{% docs column__observatory__share_active_partners_individual_only %}
total_active_partners_individual_only over total_active_partners_global, in % (integer).
{% enddocs %}

{% docs column__observatory__share_deposit_spent %}
Credit spent over credit granted, in % (integer).
{% enddocs %}

{% docs column__observatory__share_engaged_institutions %}
Credited schools that booked over credited schools, in %.
{% enddocs %}

{% docs column__observatory__share_engaged_students %}
Over eligible pupils, in % (integer).
{% enddocs %}

{% docs column__observatory__share_in_qpv %}
Current beneficiaries living in a QPV over current beneficiaries, in % (integer).
{% enddocs %}

{% docs column__observatory__share_rural %}
Current beneficiaries living in a rural municipality (INSEE density grid) over current beneficiaries, in % (integer).
{% enddocs %}

{% docs column__observatory__total_bookings %}
Used individual bookings received by the venues since EXPORT_START_DATE (January 2022); null when under the statistical secret.
{% enddocs %}

{% docs column__observatory__total_collective_bookings %}
Confirmed collective bookings over the period of the block (school year, or since EXPORT_START_DATE for venues); null when under the statistical secret.
{% enddocs %}
