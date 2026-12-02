{{ config(materialized='view') }}

select
    source_date,
    count_if(state in ('loaded', 'empty')) as complete_hours
from {{ ref('ops_archive_hours') }}
group by source_date
