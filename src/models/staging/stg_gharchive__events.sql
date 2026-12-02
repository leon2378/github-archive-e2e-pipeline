-- The columns the marts need from silver, in one place.
select
    event_id,
    event_type,
    case
        when event_type = 'PullRequestEvent' and action = 'closed'
            and coalesce(
                get_json_object(payload_json, '$.pull_request_merged'),
                get_json_object(payload_json, '$.pull_request.merged')
            ) = 'true' then 'merged'
        else action
    end as action,
    created_at,
    event_date,
    event_hour,
    actor_id,
    actor_login,
    is_bot,
    repo_id,
    repo_name,
    repo_owner,
    org_login,
    _ingested_at,
    _source_file
from {{ source('gharchive', 'silver_events') }}
