{{ config(materialized='view') }}

select
    ranked.as_of_date,
    ranked.trending_rank,
    ranked.repo_id,
    ranked.repo_name,
    queue.priority as queue_position,
    case
        when queue.repo_id is not null then 'Queued'
        when state.latest_outcome = 'not_found' then 'Not found on last check'
        when state.latest_outcome = 'blocked' then 'Blocked on last check'
        else 'Awaiting queue'
    end as status
from {{ ref('rpt_trending_repos') }} as ranked
left join {{ ref('dim_repo') }} as metadata on ranked.repo_id = metadata.repo_id
left join {{ ref('ops_repo_enrichment_queue') }} as queue on ranked.repo_id = queue.repo_id
left join {{ ref('int_repo_latest_fetch') }} as state on ranked.repo_id = state.repo_id
where metadata.repo_id is null
