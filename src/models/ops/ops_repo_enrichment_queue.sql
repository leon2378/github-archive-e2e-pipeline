{{ config(materialized='table') }}

-- Repos to fetch after this run's rankings are built, highest priority first.
-- ingestion/github_repos.py reads the top of this table, so the rules for "which repos matter"
-- live here, versioned and tested with the other models:
--   1. every repo in the trending list, with missing metadata first
--   2. IDs still awaiting a correct check after an old name resolved to another repository
--   3. the most active repos by distinct human actors on the latest day of data
--   4. already-enriched repos not checked for `enrichment_refresh_after_days`, oldest first
-- Repos found missing or blocked are skipped until `enrichment_recheck_unavailable_days` have
-- passed. Known repos carry their saved ETag, so an unchanged repo costs no API quota, and are
-- requested by immutable repository ID. The name is retained for audit and display.
-- Time is measured against the latest day of data rather than the clock, like the reports.

with latest_day as (
    select cast(as_of_date as timestamp) as as_of
    from {{ ref('ops_reporting_window') }}
),

fetch_state as (
    select * from {{ ref('int_repo_latest_fetch') }}
),

known_repos as (
    select repo_id, full_name from {{ ref('dim_repo') }}
),

identity_checks as (
    select queued_repo_id as repo_id,
        max_by(requested_name, fetched_at) as repo_name,
        max(fetched_at) filter (where fetch_outcome = 'ok' and queued_repo_id <> f.repo_id) as last_mismatch,
        max(fetched_at) filter (where queued_repo_id = f.repo_id
            and fetch_outcome in ('ok', 'not_modified', 'not_found', 'blocked')) as last_match
    from {{ ref('stg_gharchive__repo_fetches') }} as f
    where queued_repo_id is not null
    group by queued_repo_id
),

trending as (
    select
        ranked.repo_id,
        ranked.repo_name,
        'trending' as reason,
        1 as priority_group,
        row_number() over (
            order by case when known_repos.repo_id is null then 0 else 1 end, ranked.trending_rank
        ) as rank_in_group
    from {{ ref('rpt_trending_repos') }} as ranked
    left join known_repos on ranked.repo_id = known_repos.repo_id
),

most_active as (
    select
        daily.repo_id,
        daily.repo_name,
        'most_active' as reason,
        3 as priority_group,
        row_number() over (
            order by daily.unique_human_actors desc, daily.total_events desc, daily.repo_id
        ) as rank_in_group
    from {{ ref('fct_repo_daily_activity') }} as daily
    inner join latest_day on daily.event_date = to_date(latest_day.as_of)
    where daily.unique_human_actors > 0
),

refresh as (
    select
        fetch_state.repo_id,
        known_repos.full_name as repo_name,
        'refresh' as reason,
        4 as priority_group,
        row_number() over (
            order by fetch_state.last_checked_at, fetch_state.repo_id
        ) as rank_in_group
    from fetch_state
    inner join known_repos on fetch_state.repo_id = known_repos.repo_id
    cross join latest_day
    where
        fetch_state.is_available
        and fetch_state.last_checked_at
            < latest_day.as_of - interval {{ var('enrichment_refresh_after_days') }} days
),

candidates as (
    select * from trending
    union all
    select repo_id, repo_name, 'identity_repair' as reason, 2 as priority_group,
        row_number() over (order by last_mismatch, repo_id) as rank_in_group
    from identity_checks
    where last_mismatch is not null and (last_match is null or last_match < last_mismatch)
    union all
    select * from most_active
    where rank_in_group <= {{ var('enrichment_active_top_n') }}
    union all
    select * from refresh
    where rank_in_group <= {{ var('enrichment_refresh_top_n') }}
),

eligible as (
    select
        candidates.*,
        coalesce(known_repos.full_name, candidates.repo_name) as request_name,
        fetch_state.last_etag,
        fetch_state.last_checked_at,
        row_number() over (
            partition by candidates.repo_id
            order by candidates.priority_group, candidates.rank_in_group
        ) as occurrence
    from candidates
    cross join latest_day
    left join fetch_state on candidates.repo_id = fetch_state.repo_id
    left join known_repos on candidates.repo_id = known_repos.repo_id
    where candidates.reason = 'identity_repair' or not coalesce(
        fetch_state.latest_outcome in ('not_found', 'blocked')
        and fetch_state.last_checked_at
            >= latest_day.as_of - interval {{ var('enrichment_recheck_unavailable_days') }} days,
        false
    )
)

select
    row_number() over (order by priority_group, rank_in_group, repo_id) as priority,
    repo_id,
    request_name as repo_name,
    reason,
    last_etag as etag,
    last_checked_at,
    current_timestamp() as queued_at
from eligible
where occurrence = 1
