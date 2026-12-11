{{ config(materialized='view', tags=['dashboard_release']) }}

with metadata as (
    select ranked.as_of_date, ranked.trending_rank, ranked.repo_id, ranked.repo_name,
        repo.repo_id is not null as has_metadata,
        case when nullif(trim(repo.description), '') is not null or size(repo.topics) > 0 then
            to_json(named_struct(
                'repository', repo.full_name, 'description', left(trim(repo.description), 1000),
                'topics', slice(sort_array(array_distinct(repo.topics)), 1, 20),
                'language', repo.language
            ))
        end as classifier_input
    from {{ ref('rpt_trending_repos') }} as ranked
    left join {{ ref('dim_repo') }} as repo on ranked.repo_id = repo.repo_id
)

select *, sha2(concat(
    {{ dbt.string_literal(var('topic_classifier_version')) }}, '\n',
    {{ dbt.string_literal(tojson(var('repo_topic_labels'), sort_keys=true)) }}, '\n',
    classifier_input
), 256) as input_hash
from metadata
