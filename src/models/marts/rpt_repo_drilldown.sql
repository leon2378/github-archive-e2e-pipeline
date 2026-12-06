{{ config(materialized='view') }}

with trending as (
    select * from {{ ref('rpt_trending_repos') }} where trending_rank <= 20
),

calendar as (
    select r.repo_id, date_sub(r.as_of_date, cast(days.id as int)) as detail_date
    from trending as r cross join range(30) as days
),

activity as (
    select
        c.repo_id, c.detail_date, coalesce(coverage.complete_hours, 0) as complete_hours,
        case when coverage.complete_hours = 24 then coalesce(a.stars, 0) end as daily_stars,
        case when coverage.complete_hours = 24 then coalesce(a.forks, 0) end as daily_forks,
        case when coverage.complete_hours = 24 then coalesce(a.pull_requests_opened, 0) end as prs_opened,
        case when coverage.complete_hours = 24 then coalesce(a.pull_requests_merged, 0) end as prs_merged,
        case when coverage.complete_hours = 24 then
            round(100.0 * try_divide(a.bot_events, a.total_events), 1)
        end as bot_share_pct
    from calendar as c
    left join {{ ref('ops_archive_days') }} as coverage on coverage.source_date = c.detail_date
    left join {{ ref('fct_repo_daily_activity') }} as a
        on a.repo_id = c.repo_id and a.event_date = c.detail_date
),

versions as (
    select h.repo_id, h.valid_from, h.full_name, h.owner_login, h.language,
        row_number() over history as version_number,
        lag(h.full_name) over history as previous_name,
        lag(h.owner_login) over history as previous_owner,
        lag(h.language) over history as previous_language
    from {{ ref('stg_gharchive__repo_history') }} as h
    inner join trending as r on h.repo_id = r.repo_id
    window history as (partition by h.repo_id order by h.valid_from)
),

changes as (
    select repo_id, valid_from,
        date_add(date '1970-01-01', cast(floor(unix_timestamp(valid_from) / 86400) as int)) as detail_date,
        case when version_number = 1 then concat('First seen: ', full_name,
            ', owner ', coalesce(owner_login, '(none)'), ', language ', coalesce(language, '(none)'))
        else concat_ws(' · ',
            case when not (full_name <=> previous_name) then
                concat('Name: ', coalesce(previous_name, '(none)'), ' → ', coalesce(full_name, '(none)')) end,
            case when not (owner_login <=> previous_owner) then
                concat('Owner: ', coalesce(previous_owner, '(none)'), ' → ', coalesce(owner_login, '(none)')) end,
            case when not (language <=> previous_language) then
                concat('Language: ', coalesce(previous_language, '(none)'), ' → ', coalesce(language, '(none)')) end
        ) end as note
    from versions
),

daily_changes as (
    select repo_id, detail_date,
        concat_ws(' | ', transform(
            sort_array(collect_list(named_struct('observed_at', valid_from, 'note', note))),
            v -> v.note
        )) as attribute_changes
    from changes where note <> ''
    group by repo_id, detail_date
),

timeline as (
    select repo_id, detail_date, a.complete_hours, a.daily_stars, a.daily_forks,
        a.prs_opened, a.prs_merged, a.bot_share_pct, h.attribute_changes
    from activity as a full outer join daily_changes as h using (repo_id, detail_date)
)

select
    r.as_of_date, r.trending_rank, r.repo_id, r.repo_name, r.language,
    r.stars_in_window, r.stars_prior_window, r.star_growth_pct, r.forks_in_window,
    t.detail_date, t.complete_hours, t.daily_stars, t.daily_forks,
    t.prs_opened, t.prs_merged, t.bot_share_pct, t.attribute_changes
from trending as r
inner join timeline as t on r.repo_id = t.repo_id
