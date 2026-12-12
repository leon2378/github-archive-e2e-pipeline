{{ config(materialized='view', tags=['dashboard_release']) }}

-- Only the worker does ingestion. A RUN_JOB_TASK is the six-hour trigger's child run.
with
{% if target.name == 'ci' %}
runs(workspace_id, job_id, run_id, started, finished, trigger_type, result_state, termination_code) as (
    values
        ('test','worker','a',timestamp '2026-01-01 03:00',timestamp '2026-01-01 04:00','CRON',null,null),
        ('test','worker','a',timestamp '2026-01-01 04:00',timestamp '2026-01-01 04:01','CRON','SUCCEEDED','SUCCESS'),
        ('test','worker','b',timestamp '2026-01-01 09:00',timestamp '2026-01-01 09:06','RUN_JOB_TASK','SUCCEEDED','SUCCESS_WITH_FAILURES'),
        ('other','worker','c',timestamp '2026-01-01 09:00',timestamp '2026-01-01 09:01','CRON','FAILED','ERROR')
),
tasks(workspace_id, job_id, job_run_id, task_key, result_state) as (
    values ('test','worker','a','classify_repo_topics','SKIPPED'),
           ('test','worker','b','ingest_gharchive','FAILED'),
           ('test','worker','b','ingest_gharchive','FAILED'),
           ('other','worker','a','refresh_pipeline','FAILED')
),
{% else %}
runs as (
    select workspace_id, job_id, run_id, period_start_time as started, period_end_time as finished,
        trigger_type, result_state, termination_code
    from system.lakeflow.job_run_timeline
    where period_start_time >= current_timestamp() - interval 31 days
),
tasks as (
    select workspace_id, job_id, job_run_id, task_key, result_state
    from system.lakeflow.job_task_run_timeline
    where period_start_time >= current_timestamp() - interval 31 days
),
{% endif %}

worker as (
    select * from {{ ref('ops_worker_scope') }}
),
-- System tables split long runs into hourly periods. Collapse before joining task attempts.
per_run as (
    select workspace_id, job_id, run_id, min(started) as started_at, max(finished) as ended_at,
        max_by(trigger_type, finished) as trigger_type,
        max_by(result_state, finished) as result_state,
        max_by(termination_code, finished) as termination_code
    from runs inner join worker using (workspace_id, job_id)
    group by workspace_id, job_id, run_id
),
errors as (
    select workspace_id, job_id, job_run_id as run_id, sort_array(collect_set(task_key)) as names
    from tasks inner join worker using (workspace_id, job_id)
    where result_state in ('FAILED', 'ERROR', 'TIMED_OUT', 'CANCELLED', 'CANCELED')
    group by workspace_id, job_id, job_run_id
)
select run_id, started_at,
    case trigger_type when 'RUN_JOB_TASK' then 'Intraday' when 'CRON' then 'Daily'
        else trigger_type end as refresh_type,
    case when termination_code = 'SUCCESS_WITH_FAILURES' then 'Partial failure'
         when result_state = 'SUCCEEDED' and names is not null then 'Succeeded after errors'
         when result_state = 'SUCCEEDED' then 'Succeeded'
         else coalesce(termination_code, result_state, 'Pending') end as outcome,
    case when result_state is not null then timestampdiff(second, started_at, ended_at) end as elapsed_seconds,
    case when names is null then 0 else size(names) end as failed_task_count,
    array_join(names, ', ') as failed_tasks
from per_run left join errors using (workspace_id, job_id, run_id)
{% if target.name != 'ci' %}
where started_at >= current_timestamp() - interval 30 days
{% endif %}
