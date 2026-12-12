{{ config(materialized='view', tags=['dashboard_release']) }}

-- The reference may outlive a ranking. Never substitute another version of the input.
with latest as (
    select a.repo_id, a.input_hash, a.attempted_at,
        {{ repo_topic_label('a.response_json') }} as predicted_topic
    from {{ ref('fct_repo_topic_attempts') }} a
    qualify row_number() over (
        partition by a.repo_id, a.input_hash order by a.attempted_at desc
    ) = 1
)
select r.repo_id, r.review_group, r.expected_topic, r.rationale, p.predicted_topic, p.attempted_at,
    case when p.attempted_at is null then 'Not scored'
         when p.predicted_topic is null then 'No valid label'
         when r.expected_topic = p.predicted_topic then 'Match'
         else 'Mismatch' end as verdict
from {{ ref('int_topic_reference') }} r
left join latest p on p.repo_id = r.repo_id and p.input_hash = r.input_hash
