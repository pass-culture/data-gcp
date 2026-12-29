{% docs column__partition_month %}
Indicates the first day of the month the KPI refers to.
{% enddocs %}

{% docs column__partition_quarter %}
First day of the quarter the KPI refers to (January 1st, April 1st, July 1st or October 1st).
{% enddocs %}

{% docs column__updated_at %}
The actual date when the data refresh was executed.
{% enddocs %}

{% docs column__dimension_value %}
The name of the geographic agregation of the kpi, if it exists. (region name, department name)
{% enddocs %}

{% docs column__dimension_name %}
The geographic agregation of the kpi. Can be National, Regional or Departemental.
{% enddocs %}

{% docs column__numerator %}
The numerator of the computed kpi.
{% enddocs %}

{% docs column__denominator %}
The denominator of the computed kpi.
{% enddocs %}

{% docs column__kpi_name %}
The name of the kpi.
{% enddocs %}

{% docs column__kpi %}
The value of the kpi. Equals to numerator divided by denominator.
{% enddocs %}

{% docs column__aggregation %} How to aggregate `numerator` and `denominator` over several months: `flow` = sum the months, `stock` = take the last month (the value is already scholar year to date, or a snapshot). {% enddocs %}

{% docs column__reporting_scholar_year %} Scholar year (September to August) the `partition_month` belongs to. {% enddocs %}
