{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='as_of_date',
        full_refresh=false
    )
}}

-- One atomic replacement per observed date also removes repos that drop out on a rerun.
-- Retain older dates across full builds: the upstream ranking only contains its latest date.
select
    coverage.as_of_date,
    coverage.current_complete,
    sort_array(collect_list(named_struct(
        'trending_rank', ranked.trending_rank,
        'repo_id', ranked.repo_id,
        'repo_name', ranked.repo_name,
        'stars_in_window', ranked.stars_in_window,
        'forks_in_window', ranked.forks_in_window
    )) filter (where ranked.repo_id is not null)) as rankings
from {{ ref('ops_reporting_window') }} as coverage
left join {{ ref('rpt_trending_repos') }} as ranked on ranked.as_of_date = coverage.as_of_date
where coverage.as_of_date is not null
group by coverage.as_of_date, coverage.current_complete
