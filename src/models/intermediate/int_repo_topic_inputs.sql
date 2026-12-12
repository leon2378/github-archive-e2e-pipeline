{{ config(materialized='view', tags=['dashboard_release']) }}

with evidence as (
    select ranked.as_of_date, ranked.trending_rank, ranked.repo_id, ranked.repo_name,
        repo.repo_id is not null as has_metadata, repo.full_name,
        repo.description, repo.topics, repo.language, doc.summary, doc.revision,
        case
            when nullif(trim(repo.description), '') is not null or size(repo.topics) > 0
                then 'GitHub metadata'
            when doc.summary is not null then 'Pinned README'
        end as input_source
    from {{ ref('rpt_trending_repos') }} as ranked
    left join {{ ref('dim_repo') }} as repo on ranked.repo_id = repo.repo_id
    left join {{ ref('int_readme_summaries') }} as doc
        on repo.repo_id = doc.repo_id and lower(repo.full_name) = lower(doc.full_name)
        and repo.is_available and repo.visibility = 'public'
),

metadata as (
    select as_of_date, trending_rank, repo_id, repo_name, has_metadata, input_source,
        case input_source
            -- Keep the original serialization and cache key when GitHub provides evidence.
            when 'GitHub metadata' then to_json(named_struct(
                'repository', full_name, 'description', left(trim(description), 1000),
                'topics', slice(sort_array(array_distinct(topics)), 1, 20),
                'language', language
            ))
            when 'Pinned README' then to_json(named_struct(
                'repository', full_name, 'readme_summary', left(summary, 500),
                'language', language, 'readme_revision', revision
            ))
        end as classifier_input
    from evidence
)

select *, sha2(concat(
    {{ dbt.string_literal(var('topic_classifier_version')) }}, '\n',
    {{ dbt.string_literal(tojson(var('repo_topic_labels'), sort_keys=true)) }}, '\n',
    classifier_input
), 256) as input_hash
from metadata
