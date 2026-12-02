{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='event_id',
        merge_update_columns=['_last_seen_at'],
        matched_condition='DBT_INTERNAL_SOURCE._last_seen_at > DBT_INTERNAL_DEST._last_seen_at',
        liquid_clustered_by=['event_id'],
    )
}}

-- Keep the first observed event. A replay only advances the source ingestion watermark.
with arrivals as (
    select *
    from {{ ref('stg_gharchive__events') }}
    {% if is_incremental() %}
    where _ingested_at >= (
        select coalesce(max(_last_seen_at), timestamp '1970-01-01') from {{ this }}
    )
    {% endif %}
)

select
    *,
    max(_ingested_at) over (partition by event_id) as _last_seen_at
from arrivals
qualify row_number() over (
    partition by event_id
    order by _ingested_at, _source_file, created_at, repo_id, repo_name, event_type, action,
        actor_id, actor_login, org_login, event_date, event_hour
) = 1
