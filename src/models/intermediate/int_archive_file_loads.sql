{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='_source_file',
    )
}}

-- A file may be backfilled long after its source hour. Use its bronze ingestion time to pick it up.
select
    _source_file,
    count(*) as row_count,
    max(_ingested_at) as loaded_at
from {{ source('gharchive', 'bronze_events') }}
{% if is_incremental() %}
where _source_file in (
    select distinct _source_file from {{ source('gharchive', 'bronze_events') }}
    where _ingested_at >= (select coalesce(max(loaded_at), timestamp '1970-01-01') from {{ this }})
)
{% endif %}
group by _source_file
