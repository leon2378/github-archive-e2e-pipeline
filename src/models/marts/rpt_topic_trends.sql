{{ config(materialized='view', tags=['dashboard_release']) }}

-- Compare the same current repositories in both weeks, even across renames.
with cohort as (
    select r.as_of_date, r.repo_id, r.repo_name, t.ai_topic, r.trending_rank,
        r.stars_in_window, r.stars_prior_window, r.forks_in_window
    from {{ ref('rpt_trending_repos') }} r
    inner join {{ ref('rpt_repo_topics') }} t on r.repo_id = t.repo_id
        and r.as_of_date = t.as_of_date
    where t.classification_status = 'Classified' and t.ai_topic is not null
),
totals as (
    select as_of_date, ai_topic, count(*) as repositories,
        sum(stars_in_window) as stars, sum(forks_in_window) as forks,
        case when count(stars_prior_window) = count(*) then sum(stars_prior_window) end as prior_stars,
        min_by(repo_name, trending_rank) as leading_repo
    from cohort group by as_of_date, ai_topic
)

select *, stars - prior_stars as star_change,
    round(100 * try_divide(stars - prior_stars, prior_stars), 1) as growth_pct,
    round(100 * try_divide(stars, sum(stars) over (partition by as_of_date)), 1) as share_pct
from totals
