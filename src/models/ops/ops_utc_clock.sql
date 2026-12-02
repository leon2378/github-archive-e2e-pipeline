{{ config(materialized='view') }}

-- Epoch seconds keep the reporting clock in UTC regardless of the warehouse session time zone.
with clock as (select unix_timestamp(current_timestamp()) as seconds)
select
    date_add(date '1970-01-01', cast(floor(seconds / 86400) as int)) as utc_date,
    cast(floor(pmod(seconds, 86400) / 3600) as int) as utc_hour
from clock
