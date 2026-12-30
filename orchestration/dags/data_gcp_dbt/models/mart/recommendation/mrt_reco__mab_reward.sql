{{
    config(
        enabled=false,
        materialized="table",
    )
}}

-- Intentionally disabled. Do not publish a training reward table until the
-- decision-event schema, attribution timestamp, duplicate-event policy, and
-- diversity formula have been validated and agreed.
select cast(null as float64) as reward
