{% macro ci_fixture_schema() %}
    {% if target.name != 'ci' or not modules.re.fullmatch('gharchive_ci_[0-9]+_[0-9]+', target.schema) %}
        {{ exceptions.raise_compiler_error('Expected a run-specific gharchive_ci schema') }}
    {% endif %}
    {{ return(adapter.quote('workspace') ~ '.' ~ adapter.quote(target.schema)) }}
{% endmacro %}

{% macro ci_create_schema() %}
    {% do run_query('create schema ' ~ ci_fixture_schema()) %}
{% endmacro %}

{% macro ci_drop_schema() %}
    {% do run_query('drop schema if exists ' ~ ci_fixture_schema() ~ ' cascade') %}
{% endmacro %}

{% macro ci_load_legacy_facts() %}
    {% set schema = ci_fixture_schema() %}
    {% call statement('legacy_repo_fact') %}
        create table {{ schema }}.fct_repo_daily_activity using delta as
        select date '2026-01-01' as event_date, -1L as repo_id, 99L as total_events,
            timestamp '2026-03-01' as _loaded_through
    {% endcall %}
    {% call statement('legacy_hourly_fact') %}
        create table {{ schema }}.fct_hourly_activity using delta as
        select date '2026-01-01' as event_date, 0 as event_hour, 'ObsoleteEvent' as event_type,
            99L as events, timestamp '2026-03-01' as _loaded_through
    {% endcall %}
{% endmacro %}

{% macro ci_load_events(pull_requests, repaired=false) %}
    {% set schema = ci_fixture_schema() %}
    {% call statement('fixture_events') %}
        create or replace view {{ schema }}.silver_events as
        with slots as (
            select id as event_slot, id as source_slot from range(339)
            {% if repaired %}
                union all select 0, 24  -- a replay inside the recovered archive file
            {% else %}
                where id <> 24
            {% endif %}
        ),
        -- The final three slots are raw PR fixture records processed by the real ingestion code.
        -- They fall after the two complete reporting weeks, so star coverage stays comparable.
        pr_events as (
            select
                cast(get_json_object(event_json, '$.id') as bigint) as event_slot,
                get_json_object(event_json, '$.type') as event_type,
                get_json_object(event_json, '$.payload') as payload_json
            from values
            {% for event in pull_requests %}
                ({{ dbt.string_literal(dbt.escape_single_quotes(tojson(event))) }}){{ ',' if not loop.last }}
            {% endfor %}
            as raw(event_json)
        ),
        events as (
            select *,
                timestampadd(hour, event_slot, timestamp '2026-01-01') as created_at,
                timestampadd(hour, source_slot, timestamp '2026-01-01') as source_hour
            from slots
        )
        select cast(events.event_slot as string) as event_id, coalesce(pr.event_type, 'WatchEvent') as event_type,
            coalesce(get_json_object(pr.payload_json, '$.action'), 'started') as action, pr.payload_json,
            created_at, cast(created_at as date) as event_date, hour(created_at) as event_hour,
            1L as actor_id, 'human' as actor_login, false as is_bot, 1L as repo_id,
            'demo/repo' as repo_name, 'demo' as repo_owner, 'demo' as org_login,
            concat('/events/', date_format(source_hour, 'yyyy-MM-dd-H'), '.json.gz') as _source_file,
            case when source_slot = 24 then timestamp '2026-02-01' else source_hour end as _ingested_at
        from events
        left join pr_events as pr on events.event_slot = pr.event_slot
    {% endcall %}
    {% call statement('fixture_bronze') %}
        create or replace view {{ schema }}.bronze_events as
        select _source_file, _ingested_at from {{ schema }}.silver_events
    {% endcall %}
    {% call statement('fixture_attempts') %}
        create or replace view {{ schema }}.archive_hour_attempts as
        with hours as (
            select id, cast(timestampadd(hour, id, timestamp '2026-01-01') as string) as source_hour
            from range(339)
        )
        select source_hour,
            timestamp '2026-02-01' as checked_at, true as continuous,
            'uploaded' as status, case when id = 24 then 2L else 1L end as rows_written
        from hours where id <> 5  -- one already-loaded legacy file has no receipt
            {% if not repaired %} and id <> 24 {% endif %}
        union all
        select source_hour, timestamp '2026-01-01', true, 'planned', cast(null as bigint)
        from hours where id in (0, 338)
        union all
        select '2025-12-01 13:00:00', timestamp '2026-02-01', false, 'skipped', 0L
    {% endcall %}
{% endmacro %}

{% macro ci_load_repos(enriched=true, description='A toolkit for training and evaluating neural networks') %}
    {% set schema = ci_fixture_schema() %}
    {% call statement('fixture_repo_receipts') %}
        create or replace view {{ schema }}.bronze_repos as
        select http_status, concat('/landing/repos/', cast(date_add(date '1970-01-01',
            cast(floor(unix_timestamp() / 86400) as int) + day_offset) as string),
            '/repos-batch.json.gz') as _source_file
        from values (0, 200), (0, 304), (0, 403), (0, 404), (0, 451), (0, 500), (-1, 200)
            {% if enriched %}, (0, 200){% endif %}
            as checks(day_offset, http_status)
    {% endcall %}
    {% call statement('fixture_fetches') %}
        create or replace view {{ schema }}.silver_repo_fetches as
        select 1L as repo_id, 1L as queued_repo_id, 'demo/repo' as requested_name,
            'demo/repo' as full_name, timestamp '2026-01-14' as fetched_at, 200 as http_status,
            'ok' as fetch_outcome, 'demo-etag' as etag, 500L as stargazers_count,
            1L as forks_count, 1L as open_issues_count, 1L as subscribers_count,
            timestamp '2026-01-14' as pushed_at, timestamp '2026-01-14' as _ingested_at
        {% if not enriched %}where false{% endif %}
    {% endcall %}
    {% call statement('fixture_history') %}
        create or replace view {{ schema }}.silver_repo_history as
        select 1L as repo_id, full_name, owner_login, 'User' as owner_type,
            {{ dbt.string_literal(dbt.escape_single_quotes(description)) }} as description,
            cast(null as string) as homepage, language,
            array('test') as topics, 'MIT' as license_spdx_id, false as is_fork,
            cast(null as string) as parent_full_name, is_archived, false as is_disabled,
            false as is_template, 'public' as visibility, 'main' as default_branch,
            timestamp '2020-01-01' as repo_created_at, valid_from as __START_AT, valid_to as __END_AT
        from values
            ('first/repo', 'first', null, false, timestamp '2025-12-01', timestamp '2026-01-07'),
            ('first/repo', 'first', null, true, timestamp '2026-01-07', timestamp '2026-01-14'),
            ('demo/repo', 'demo', 'Python', false, timestamp '2026-01-14', cast(null as timestamp))
            as versions(full_name, owner_login, language, is_archived, valid_from, valid_to)
        {% if not enriched %}where false{% endif %}
    {% endcall %}
{% endmacro %}

{% macro ci_seed_rank_history() %}
    {% set schema = ci_fixture_schema() %}
    -- Two observed dates with a gap, plus a member that must disappear on the next same-date build.
    {% call statement('seed_older_rankings') %}
        insert into {{ schema }}.int_daily_ranking_snapshots
        select day, true, array(named_struct(
            'trending_rank', position, 'repo_id', 1L, 'repo_name', 'old/repo',
            'stars_in_window', 3L, 'forks_in_window', 0L
        ))
        from values (date '2026-01-11', 2), (date '2026-01-13', 21) as fixture(day, position)
    {% endcall %}
    {% call statement('seed_stale_member') %}
        update {{ schema }}.int_daily_ranking_snapshots
        set rankings = array(named_struct(
            'trending_rank', 1, 'repo_id', 999L, 'repo_name', 'stale/repo',
            'stars_in_window', 3L, 'forks_in_window', 0L
        ))
        where as_of_date = date '2026-01-14'
    {% endcall %}
{% endmacro %}

{% macro ci_assert_activity(repaired=false) %}
    {% set schema = ci_fixture_schema() %}
    {% set expected = 339 if repaired else 338 %}
    {% set check %}
        select
            (select sum(total_events) from {{ schema }}.fct_repo_daily_activity) = {{ expected }}
            and (select sum(events) from {{ schema }}.fct_hourly_activity) = {{ expected }}
            and (select count(*) from {{ schema }}.int_events_by_id
                where (event_id in ('336', '337') and action = 'merged')
                   or (event_id = '338' and action = 'closed')) = 3
            and exists (
                select 1 from {{ schema }}.fct_repo_daily_activity
                where event_date = date '2026-01-15' and repo_id = 1
                    and total_events = 3 and pull_requests_merged = 2
            )
            and (select count(*) from {{ schema }}.ops_archive_hours where state = 'missing')
                = {{ 0 if repaired else 1 }}
            and exists (
                select 1 from {{ schema }}.ops_archive_hours
                where source_hour = timestamp_ntz '2025-12-01 13:00:00' and state = 'empty'
            )
            and exists (
                select 1 from {{ schema }}.rpt_trending_repos
                where repo_id = 1 and as_of_date = date '2026-01-14' and stars_in_window = 168
                and {% if repaired %} stars_prior_window = 168 and star_growth_pct = 0
                    {% else %} stars_prior_window is null and star_growth_pct is null {% endif %}
            )
    {% endset %}
    {% if execute and not run_query(check).rows[0][0] %}
        {{ exceptions.raise_compiler_error('Unexpected hourly totals or trending comparison in the CI fixture') }}
    {% endif %}
{% endmacro %}
