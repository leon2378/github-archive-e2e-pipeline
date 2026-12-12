{{ config(materialized='view', tags=['dashboard_release']) }}

-- Compare each available hour in the newest seven-day span with up to eight earlier
-- observations of that weekday and UTC hour. Pending or missing archives never become zeros.
with volume as (
    select event_date, event_hour, sum(events) as events
    from {{ ref('fct_hourly_activity') }}
    group by event_date, event_hour
),
observed as (
    select a.source_hour, coalesce(v.events, 0) as events
    from {{ ref('ops_archive_hours') }} a
    left join volume v on v.event_date = a.source_date and v.event_hour = hour(a.source_hour)
    where a.state in ('loaded', 'empty')
),
recent as (
    select * from observed
    where source_hour > (select max(source_hour) - interval 7 days from observed)
),
history as (
    select r.source_hour, r.events, h.events as historical,
        median(h.events) over (partition by r.source_hour) as baseline
    from recent r
    left join observed h
        on h.source_hour between r.source_hour - interval 56 days and r.source_hour - interval 7 days
        and dayofweek(h.source_hour) = dayofweek(r.source_hour)
        and hour(h.source_hour) = hour(r.source_hour)
),
stats as (
    select source_hour, events, baseline, count(historical) as samples,
        median(abs(historical - baseline)) as mad
    from history
    group by source_hour, events, baseline
),
bounds as (
    -- Three scaled median absolute deviations with relative and absolute noise floors.
    select *, greatest(100.0, 0.5 * baseline, 3 * 1.4826 * mad) as threshold_events
    from stats
)
select source_hour, events, samples, baseline, mad, threshold_events,
    round(100 * try_divide(events - baseline, baseline), 1) as change_pct,
    case when samples < 4 then 'Insufficient history'
         when events - baseline >= threshold_events then 'Spike'
         when baseline - events >= threshold_events then 'Drop'
         else 'Typical' end as signal
from bounds
