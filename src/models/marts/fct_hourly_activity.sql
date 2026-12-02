{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        on_schema_change='append_new_columns',
        not_matched_by_source_condition='DBT_INTERNAL_DEST._first_loaded_at is null',
        not_matched_by_source_action='delete',
        unique_key=['event_date', 'event_hour', 'event_type'],
        liquid_clustered_by=['event_date'],
    )
}}

-- Event volume per UTC hour and event type: powers the "when does GitHub work" heatmap
-- and the bot-share trend.
with events as (
    select *
    from {{ ref('int_events_by_id') }}
    where {{ changed_dates_filter(ref('int_events_by_id')) }}
)

select
    event_date,
    event_hour,
    event_type,
    count(*) as events,
    count_if(is_bot) as bot_events,
    count(distinct actor_id) as unique_actors,
    min(_ingested_at) as _first_loaded_at,
    max(_last_seen_at) as _loaded_through
from events
group by event_date, event_hour, event_type
