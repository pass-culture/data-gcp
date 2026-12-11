# Observatory site exports

{% docs column__observatory__territory_code %}
Page code of the observatory site: FR, R84 (region), R01 (overseas region), D69 (department), COM.
{% enddocs %}

{% docs column__observatory__avg_actual_amount_spent_at_expiration %}
Average amount spent, in euros (série « Dépensé »).
{% enddocs %}

{% docs column__observatory__avg_deposit_amount_at_expiration %}
Average amount granted over the whole pass Culture life, in euros (série « Octroyé »).
{% enddocs %}

{% docs column__observatory__coverage_rate %}
Coverage rate in %, one decimal; can exceed 100 in a department.
{% enddocs %}

{% docs column__observatory__grouped_labels %}
Labels grouped in « Autres »; empty on the other rows.
{% enddocs %}

{% docs column__observatory__is_collective_secret %}
True when the collective totals are secret (null).
{% enddocs %}

{% docs column__observatory__is_individual_secret %}
True when the individual totals are secret (null).
{% enddocs %}

{% docs column__observatory__item_code %}
Internal code of the row, stable from one file to the next; autres for « Autres ».
{% enddocs %}

{% docs column__observatory__item_label %}
Public label of the row (exp_base__label_* tables), the code when it has none.
{% enddocs %}

{% docs column__observatory__item_rank %}
Rank of the row in the page, 1 = largest; « Autres » comes last.
{% enddocs %}

{% docs column__observatory__item_share %}
Share of the row in the page, in % (integer, one decimal for formats).
{% enddocs %}

{% docs column__observatory__item_value %}
Count of the row.
{% enddocs %}

{% docs column__observatory__last_month %}
Last month of the export (export_last_month): the semester cut-off, 2026-12 in January.
{% enddocs %}

{% docs column__observatory__period %}
Quarter, YYYY-Qn (2026-Q4).
{% enddocs %}

{% docs column__observatory__quarter_month %}
First month of the quarter of expiration.
{% enddocs %}

{% docs column__observatory__scholar_year %}
School year shown (export_scholar_year): the last closed one until January, the current one from February.
{% enddocs %}

{% docs column__observatory__scholar_year_last_month %}
Last month of the school year read.
{% enddocs %}

{% docs column__observatory__series_code %}
Code of the series in the block.
{% enddocs %}

{% docs column__observatory__series_label %}
French label of the series.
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

{% docs column__observatory__snapshot_month %}
Month of the ADAGE snapshot read.
{% enddocs %}

{% docs column__observatory__total_bookings %}
Used individual bookings received by the venues since EXPORT_START_DATE (January 2022); null when under the statistical secret.
{% enddocs %}

{% docs column__observatory__total_collective_bookings %}
Confirmed collective bookings over the period of the block (school year, or since EXPORT_START_DATE for venues); null when under the statistical secret.
{% enddocs %}
