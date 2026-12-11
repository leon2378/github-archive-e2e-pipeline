{{
    config(materialized='incremental', incremental_strategy='merge',
        unique_key=['repo_id', 'input_hash', 'attempt_date'], full_refresh=false,
        tags=['dashboard_release'])
}}
{% set inputs = ref('int_repo_topic_inputs') %}
{% set clock = ref('ops_utc_clock') %}
{% set budget = var('topic_daily_limit', 3 if target.name == 'dev' else 25) | int %}

{% set bootstrap = var('bootstrap_repo_topics', false) and not is_incremental() %}
{% if (var('classify_repo_topics', false) or bootstrap) and budget > 0 %}
with candidates as (
    select i.repo_id, i.input_hash, i.classifier_input, c.utc_date as attempt_date,
        row_number() over (order by i.trending_rank, i.repo_id) as position
    from {{ inputs }} as i cross join {{ clock }} as c
    where i.input_hash is not null
    {% if is_incremental() %}
        and not exists (
            select 1 from {{ this }} as old
            where old.repo_id = i.repo_id and old.input_hash = i.input_hash
              and (old.attempt_date = c.utc_date or {{ repo_topic_label('old.response_json') }} is not null)
        )
    {% endif %}
),

batch as (
    select * from candidates
    where position <= {{ 1 if bootstrap else budget }}
    {% if is_incremental() %}
        - (select count(*) from {{ this }} cross join {{ clock }} where attempt_date = utc_date)
    {% endif %}
)

select repo_id, input_hash, attempt_date, current_timestamp() as attempted_at,
    to_json(ai_classify(classifier_input,
        {{ dbt.string_literal(tojson(var('repo_topic_labels'), sort_keys=true)) }},
        map('version', {{ dbt.string_literal(var('topic_classifier_version')) }})
    )) as response_json
from batch
{% else %}
-- Existing caches and ordinary dbt builds require no inference.
select cast(null as bigint) as repo_id, cast(null as string) as input_hash,
    cast(null as date) as attempt_date, cast(null as timestamp) as attempted_at,
    cast(null as string) as response_json
where false
{% endif %}
