# Observatory site exports: dimensions

Page, period, series and breakdown keys, and secret flags, of the exp_observatory__* tables.

{% docs column__observatory__territory_code %}
Page code of the observatory site: FR, R84 (region), R01 (overseas region), D69 (department), COM.
{% enddocs %}

{% docs column__observatory__last_month %}
Last month of the export (export_last_month): the semester cut-off, 2026-12 in January.
{% enddocs %}

{% docs column__observatory__scholar_year %}
School year shown (export_scholar_year): the school year of the last month, running or not (2026-2027 for 2026-11).
{% enddocs %}

{% docs column__observatory__scholar_year_last_month %}
Last month of the school year read.
{% enddocs %}

{% docs column__observatory__snapshot_month %}
Month of the ADAGE snapshot read.
{% enddocs %}

{% docs column__observatory__quarter_month %}
First month of the quarter of expiration.
{% enddocs %}

{% docs column__observatory__period %}
Quarter, YYYY-Qn (2026-Q4).
{% enddocs %}

{% docs column__observatory__age_label %}
Age shown on the site: milestone_age - 1 (« 17 ans » for 18, « 18 ans » for 19).
{% enddocs %}

{% docs column__observatory__engaged_share_scholar_year %}
School year of the point: the year shown (export_scholar_year) or the previous one.
{% enddocs %}

{% docs column__observatory__item_rank %}
Rank of the row in the page, 1 = largest; « Autres » comes last.
{% enddocs %}

{% docs column__observatory__item_code %}
Internal code of the row, stable from one file to the next; autres for « Autres ».
{% enddocs %}

{% docs column__observatory__item_label %}
Public label of the row (exp_base__label_* tables), the code when it has none.
{% enddocs %}

{% docs column__observatory__grouped_labels %}
Labels grouped in « Autres »; empty on the other rows.
{% enddocs %}

{% docs column__observatory__is_individual_secret %}
True when the individual totals are secret (null).
{% enddocs %}

{% docs column__observatory__is_collective_secret %}
True when the collective totals are secret (null).
{% enddocs %}
