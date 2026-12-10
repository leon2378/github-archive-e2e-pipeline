-- Check the versions Lakeflow actually wrote, including fetched renames and replayed snapshots.
with versions as (
    select repo_id, valid_from, valid_to, full_name,
        struct(full_name, owner_login, language, topics, license_spdx_id,
            is_archived, is_disabled, visibility) as attributes
    from {{ ref('stg_gharchive__repo_history') }}
),

ordered as (
    select *, lag(attributes) over (partition by repo_id order by valid_from) as previous
    from versions
)

select repo_id, valid_from as checked_at, 'duplicate_version' as problem
from ordered
where attributes <=> previous

union all

select f.repo_id, f.fetched_at as checked_at, 'missing_or_incorrect_name' as problem
from {{ ref('stg_gharchive__repo_fetches') }} as f
left join versions as v
    on f.repo_id = v.repo_id and f.fetched_at >= v.valid_from
    and (v.valid_to is null or f.fetched_at < v.valid_to)
where f.fetch_outcome = 'ok' and f.full_name is not null
    and not (f.full_name <=> v.full_name)
