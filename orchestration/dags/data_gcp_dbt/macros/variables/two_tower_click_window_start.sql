{#
    First day of the two-tower v2 click history: run date - two_tower_click_history_months
    (default 25: two years of training before the evaluation cutoff, plus the test
    month). Independent of ml_reco__training_data_click (6 months, v1 training).
#}
{%- macro two_tower_click_window_start() -%}
    date_sub(
        date("{{ ds() }}"),
        interval {{ var("two_tower_click_history_months", 25) }} month
    )
{%- endmacro -%}
