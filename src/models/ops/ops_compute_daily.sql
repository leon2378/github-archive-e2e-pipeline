{{ config(materialized='view', tags=['dashboard_release']) }}

-- Track usage for this bundle only. Free Edition has no invoice. List prices are illustrative.
with
{% if target.name == 'ci' %}
clock as (select date '2026-01-15' as utc_date),
meter(record_id, usage_date, component, sku_name, cloud, usage_start_time, units) as (
    values
        ('a', date '2026-01-14', 'Worker', 'A', 'test', timestamp '2026-01-14 01:00', 4.0),
        ('b', date '2026-01-14', 'Worker', 'A', 'test', timestamp '2026-01-14 01:00', -4.0),
        ('c', date '2026-01-14', 'Worker', 'A', 'test', timestamp '2026-01-14 01:00', 1.0),
        ('d', date '2026-01-14', 'Pipeline', 'A', 'test', timestamp '2026-01-14 02:00', 2.0),
        ('e', date '2026-01-15', 'Worker', 'B', 'test', timestamp '2026-01-15 01:00', 0.5),
        ('f', date '2026-01-15', 'Pipeline', 'A', 'test', timestamp '2026-01-15 02:00', 1.0)
),
prices(sku_name, cloud, price_start_time, price_end_time, usd) as (
    values
        ('A', 'test', timestamp '2025-01-01', timestamp '2026-01-14 02:00', 0.4),
        ('A', 'test', timestamp '2026-01-14 02:00', null, 0.6)
),
{% else %}
clock as (select utc_date from {{ ref('ops_utc_clock') }}),
worker as (
    select * from {{ ref('ops_worker_scope') }}
),
pipelines as (
    select workspace_id, pipeline_id, name, delete_time from system.lakeflow.pipelines
    where workspace_id in (select workspace_id from worker)
    qualify row_number() over (partition by workspace_id, pipeline_id order by change_time desc) = 1
),
meter as (
    select u.record_id, u.usage_date,
        case when p.pipeline_id is not null then 'Pipeline' else 'Worker' end as component,
        u.sku_name, u.cloud, u.usage_start_time, u.usage_quantity as units
    from system.billing.usage u
    left join worker w on u.workspace_id = w.workspace_id and u.usage_metadata.job_id = w.job_id
    left join pipelines p on u.workspace_id = p.workspace_id
        and u.usage_metadata.dlt_pipeline_id = p.pipeline_id
        and p.name = '[{{ target.name }}] gharchive_etl' and p.delete_time is null
    where (w.job_id is not null or p.pipeline_id is not null)
        and u.usage_unit = 'DBU' and u.usage_date >= (select date_sub(utc_date, 29) from clock)
),
prices as (
    select sku_name, cloud, price_start_time, price_end_time, pricing.effective_list.default as usd
    from system.billing.list_prices where currency_code = 'USD' and usage_unit = 'DBU'
),
{% endif %}

priced as (
    select m.*, p.usd
    from meter m left join prices p on p.sku_name = m.sku_name and p.cloud = m.cloud
        and m.usage_start_time >= p.price_start_time
        and (p.price_end_time is null or m.usage_start_time < p.price_end_time)
    qualify row_number() over (partition by m.record_id order by p.price_start_time desc) = 1
),
billing as (
    -- Preserve negative corrections and leave incomplete price comparisons blank.
    select usage_date,
        sum(case when component = 'Worker' then units else 0 end) as worker_dbu,
        sum(case when component = 'Pipeline' then units else 0 end) as pipeline_dbu,
        sum(units) as dbu,
        case when count(usd) = count(*) then sum(units * usd) end as list_usd
    from priced group by usage_date
),
loads as (
    select date_add(date '1970-01-01', cast(floor(unix_timestamp(loaded_at) / 86400) as int)) as load_date,
        sum(row_count) as bronze_rows
    from {{ ref('int_archive_file_loads') }}
    group by 1
),
inference as (
    select attempt_date, count(*) as ai_attempts
    from {{ ref('fct_repo_topic_attempts') }} group by attempt_date
),
days as (
    select explode(sequence(date_sub(utc_date, 29), utc_date, interval 1 day)) as usage_date from clock
)
select d.usage_date, b.worker_dbu, b.pipeline_dbu, b.dbu, b.list_usd, l.bronze_rows,
    round(try_divide(1000000.0 * b.dbu, l.bronze_rows), 4) as dbu_per_million,
    coalesce(i.ai_attempts, 0) as ai_attempts,
    case when b.dbu is null then 'No usage records'
         when b.list_usd is null then 'Missing price'
         else 'List comparison' end as price_status
from days d
left join billing b on d.usage_date = b.usage_date
left join loads l on d.usage_date = l.load_date
left join inference i on d.usage_date = i.attempt_date
