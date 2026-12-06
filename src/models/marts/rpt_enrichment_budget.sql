{{ config(materialized='view') }}

-- completed_today() charges durable outcomes to the UTC folder in which a run started.
-- Keep the folder boundary even if a check finished after midnight.
with receipts as (
    select
        count_if(http_status in (200, 403, 404, 451)) as requests_used,
        count_if(http_status = 304) as not_modified
    from {{ source('gharchive', 'bronze_repos') }}
    cross join {{ ref('ops_utc_clock') }} as clock
    where regexp_extract(_source_file,
        '/repos/([0-9]{4}-[0-9]{2}-[0-9]{2})/repos-[^/]*[.]json[.]gz$', 1)
        = cast(clock.utc_date as string)
),

backlog as (
    select count(*) as trending_without_metadata,
        count_if(queue_position is not null) as waiting_in_queue
    from {{ ref('rpt_enrichment_backlog') }}
)

select
    clock.utc_date as budget_date,
    {{ var('enrich_max_requests', 50 if target.name == 'dev' else 1500) | int }} as daily_limit,
    receipts.requests_used,
    greatest(daily_limit - receipts.requests_used, 0) as requests_remaining,
    receipts.not_modified,
    backlog.trending_without_metadata,
    backlog.waiting_in_queue
from {{ ref('ops_utc_clock') }} as clock
cross join receipts
cross join backlog
