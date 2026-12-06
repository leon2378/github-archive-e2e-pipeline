{{ config(materialized='view') }}

with snapshots as (
    select * from {{ ref('int_daily_ranking_snapshots') }} where current_complete
),

ranks as (
    select snapshot.as_of_date, entry.*
    from snapshots as snapshot
    lateral view explode(snapshot.rankings) expanded as entry
)

select
    today.*,
    yesterday.trending_rank as previous_rank,
    yesterday.trending_rank - today.trending_rank as places_climbed,
    case when prior_day.as_of_date is not null then
        today.trending_rank <= 20 and coalesce(yesterday.trending_rank > 20, true)
    end as entered_top_20,
    count_if(today.trending_rank <= 20) over (
        partition by today.repo_id order by today.as_of_date rows unbounded preceding
    ) as days_in_top_20
from ranks as today
left join snapshots as prior_day on prior_day.as_of_date = date_sub(today.as_of_date, 1)
left join ranks as yesterday
    on yesterday.as_of_date = prior_day.as_of_date and yesterday.repo_id = today.repo_id
