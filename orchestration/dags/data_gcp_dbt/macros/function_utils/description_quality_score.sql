{% macro description_quality_score(
    description_col,
    ideal_words=none,
    tolerance=1.0,
    min_word_length=3,
    precision=3
) %}
    {%- set word_regex = "[a-zà-ÿ0-9]{" ~ min_word_length ~ ",}" -%}
    round(
        (
            select
                case
                    when total_words <= 1
                    then 0.0
                    else
                        -- 1. Lexical diversity: Herdan's C / Log TTR
                        (ln(unique_words) / ln(total_words))
                        {%- if ideal_words is not none %}
                            -- 2. Smooth length regularization (log-normal kernel)
                            * exp(
                                - pow(ln(total_words) - ln({{ ideal_words }}), 2)
                                / (2 * pow({{ tolerance }}, 2))
                            )
                        {%- endif %}
                end
            from
                (
                    select
                        cast(array_length(words) as float64) as total_words,
                        cast(
                            (
                                select count(distinct w) from unnest(words) as w
                            ) as float64
                        ) as unique_words
                    from
                        (
                            select
                                regexp_extract_all(
                                    lower(coalesce({{ description_col }}, '')),
                                    r'{{ word_regex }}'
                                ) as words
                        )
                )
        ),
        {{ precision }}
    )
{% endmacro %}
