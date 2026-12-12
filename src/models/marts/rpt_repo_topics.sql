{{ config(materialized='view', tags=['dashboard_release']) }}

with latest as (
    select repo_id, input_hash, attempted_at, {{ repo_topic_label('response_json') }} as ai_topic
    from {{ ref('fct_repo_topic_attempts') }}
    qualify row_number() over (partition by repo_id, input_hash order by attempted_at desc) = 1
)

select i.as_of_date, i.trending_rank, i.repo_id, i.repo_name, i.input_source, t.ai_topic, t.attempted_at,
    case when not i.has_metadata then 'Awaiting metadata'
         when i.input_hash is null then 'Insufficient metadata'
         when t.ai_topic is not null then 'Classified'
         when t.attempted_at is not null then 'Retry pending'
         else 'Queued' end as classification_status
from {{ ref('int_repo_topic_inputs') }} as i
left join latest as t on i.repo_id = t.repo_id and i.input_hash = t.input_hash
