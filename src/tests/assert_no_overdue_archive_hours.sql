{{ config(tags=['archive_health']) }}

select source_hour, state
from {{ ref('ops_archive_hours') }}
where state in ('missing', 'landed')
  and cast(concat(cast(source_hour as string), 'Z') as timestamp) < current_timestamp() - interval 36 hours
