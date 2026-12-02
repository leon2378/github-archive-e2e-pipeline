{{ config(materialized='view') }}

with clock as (select * from {{ ref('ops_utc_clock') }}),

hours as (
    select clock.utc_date, clock.utc_hour, cast(slots.id as int) as event_hour
    from clock cross join range(24) as slots
    where slots.id <= clock.utc_hour
),

audit as (select * from {{ ref('ops_archive_hours') }}),

latest as (
    select max(case when state = 'loaded' then source_hour end) as latest_loaded_hour
    from audit
),

activity as (
    select a.event_date, a.event_hour, sum(a.events) as events, sum(a.bot_events) as bot_events
    from {{ ref('fct_hourly_activity') }} as a
    inner join clock on a.event_date = clock.utc_date
    group by a.event_date, a.event_hour
)

select
    hours.utc_date,
    hours.event_hour,
    case
        when audit.state in ('loaded', 'empty') then audit.state
        when audit.state = 'landed' then 'awaiting complete load'
        when hours.event_hour = hours.utc_hour and audit.state is null then 'in progress'
        else 'awaiting archive'
    end as archive_status,
    case when audit.state in ('loaded', 'empty') then coalesce(activity.events, 0) end as events,
    case when audit.state in ('loaded', 'empty') then
        round(100.0 * try_divide(activity.bot_events, activity.events), 1)
    end as bot_share_pct,
    latest.latest_loaded_hour
from hours
cross join latest
left join audit on audit.source_date = hours.utc_date and hour(audit.source_hour) = hours.event_hour
left join activity on activity.event_date = hours.utc_date and activity.event_hour = hours.event_hour
