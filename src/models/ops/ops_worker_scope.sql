{{ config(materialized='view', tags=['dashboard_release']) }}

-- Use the bundle warehouse to scope system tables to this workspace and target.
-- Jobs and pipelines retain multiple change records. Resolve the current names first.
{% if target.name == 'ci' %}
select 'test' as workspace_id, 'worker' as job_id
{% else %}
with scope as (
    select distinct workspace_id from system.compute.warehouses
    where warehouse_id = {{ dbt.string_literal(dbt.escape_single_quotes(
        var('warehouse_id', env_var('DBT_WAREHOUSE_ID', '')) | string)) }}
),

latest as (
    select j.workspace_id, j.job_id, j.name, j.delete_time
    from system.lakeflow.jobs j inner join scope using (workspace_id)
    qualify row_number() over (
        partition by j.workspace_id, j.job_id order by change_time desc
    ) = 1
)

select workspace_id, job_id from latest
where name = '[{{ target.name }}] gharchive_daily' and delete_time is null
{% endif %}
