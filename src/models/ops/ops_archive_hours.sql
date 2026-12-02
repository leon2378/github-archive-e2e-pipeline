{{ config(materialized='table') }}

-- Compare requests and upload receipts to actual bronze rows, including pre-audit files.
with attempts as (
    select
        cast(source_hour as timestamp_ntz) as source_hour,
        bool_or(continuous and status = 'planned') as scheduled,
        bool_or(status in ('uploaded', 'skipped')) as landed,
        max(rows_written) as rows_written,
        max(checked_at) as last_attempt_at
    from {{ source('gharchive', 'archive_hour_attempts') }}
    group by cast(source_hour as timestamp_ntz)
),

loaded as (
    select
        cast(concat(
            regexp_extract(_source_file, '/([0-9]{4}-[0-9]{2}-[0-9]{2})-[0-9]+[.]json[.]gz$', 1),
            ' ', lpad(regexp_extract(_source_file, '-([0-9]+)[.]json[.]gz$', 1), 2, '0'),
            ':00:00'
        ) as timestamp_ntz) as source_hour,
        sum(row_count) as bronze_rows
    from {{ ref('int_archive_file_loads') }}
    where _source_file rlike '/[0-9]{4}-[0-9]{2}-[0-9]{2}-[0-9]{1,2}[.]json[.]gz$'
    group by 1
),

scheduled_bounds as (
    select min(source_hour) as first_hour, max(source_hour) as last_hour
    from attempts where scheduled
),

hours as (
    -- Bridge missed production runs. Ad hoc backfills and sparse dev runs claim only their hours.
    select explode(sequence(first_hour, last_hour, interval 1 hour)) as source_hour
    from scheduled_bounds
    union
    select source_hour from attempts
    union
    select source_hour from loaded
)

select
    hours.source_hour,
    cast(hours.source_hour as date) as source_date,
    case
        when loaded.bronze_rows > 0 and (
            attempts.rows_written is null or attempts.rows_written = loaded.bronze_rows
        ) then 'loaded'
        when attempts.rows_written = 0 and loaded.bronze_rows is null then 'empty'
        when attempts.landed or loaded.bronze_rows > 0 then 'landed'
        else 'missing'
    end as state,
    attempts.rows_written,
    loaded.bronze_rows,
    attempts.last_attempt_at
from hours
left join attempts using (source_hour)
left join loaded using (source_hour)
