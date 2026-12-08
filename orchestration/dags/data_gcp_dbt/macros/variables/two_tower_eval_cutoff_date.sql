{#
    Cutoff date T of the two-tower offline evaluation: the model is trained on the
    clicks before T and evaluated on the clicks from T on, with every feature
    valued at T. T = run date - two_tower_eval_cutoff_days (default 30).
#}
{%- macro two_tower_eval_cutoff_date() -%}
    date_sub(
        date("{{ ds() }}"), interval {{ var("two_tower_eval_cutoff_days", 30) }} day
    )
{%- endmacro -%}
