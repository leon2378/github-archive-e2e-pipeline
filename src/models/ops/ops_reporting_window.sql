{{ config(materialized='view') }}
{% set days = var('trending_window_days') %}

with days as (
    select * from {{ ref('ops_archive_days') }}
),

anchor as (
    select max(case when complete_hours = 24 then source_date end) as as_of_date
    from days
),

coverage as (
    select
        anchor.as_of_date,
        coalesce(sum(case when days.source_date > date_sub(anchor.as_of_date, {{ days }})
            then days.complete_hours else 0 end), 0) as current_hours,
        coalesce(sum(case when days.source_date <= date_sub(anchor.as_of_date, {{ days }})
            then days.complete_hours else 0 end), 0) as prior_hours
    from anchor
    left join days on days.source_date <= anchor.as_of_date
        and days.source_date > date_sub(anchor.as_of_date, {{ 2 * days }})
    group by anchor.as_of_date
)

select
    *,
    {{ 24 * days }} as expected_hours,
    current_hours = {{ 24 * days }} as current_complete,
    prior_hours = {{ 24 * days }} as prior_complete
from coverage
