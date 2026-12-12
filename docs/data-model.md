# Data model

[README](../README.md) · [Deployment](setup.md) · [Dashboard guide](operations.md) · [Design decisions](design.md)

## Where the data lives

The [ingestion scripts](../ingestion/) write compressed files to a Unity Catalog volume.
[Lakeflow transformations](../src/gharchive_etl/transformations/) use Auto Loader to read those files.
The bronze tables preserve the landed records. Silver applies types and quality checks.
[dbt sources](../src/models/staging/_sources.yml) connect the resulting Delta tables to the reporting models.

| Target | Lakeflow tables | dbt models and views |
|---|---|---|
| Development | `workspace.gharchive_dev` | `workspace.gharchive_dev_gold` |
| Production | `workspace.gharchive` | `workspace.gharchive_gold` |

## Query weekly activity

The [Unity Catalog metric view](../src/models/marts/metric_repo_activity.sql) defines events,
stars, pull requests, releases, active repositories and bot share. This example groups activity
into calendar weeks. The dashboard leaderboard uses a rolling seven-day window instead.

```sql
SELECT date_trunc('WEEK', event_date) AS week,
       MEASURE(stars) AS stars,
       MEASURE(active_repos) AS active_repos
FROM workspace.gharchive_gold.metric_repo_activity
GROUP BY date_trunc('WEEK', event_date)
ORDER BY week DESC
LIMIT 12
```

`active_repos` counts distinct repository IDs across the chosen dates. Adding daily counts
would count a repository again each day it appears. Bot share uses the ratio of total bot
events to total events over the selection.

## Sources and staging

| Lakeflow table | Content |
|---|---|
| `archive_hour_attempts` | Planned archive hours, upload outcomes and receipts, including zero-row files |
| `bronze_events` | Landed events with their archive paths |
| `bronze_repos` | GitHub API fetch receipts with their budget dates |
| `silver_events` | Typed events that meet the pipeline expectations |
| `silver_repo_fetches` | Check results, ETags and repository metrics |
| `silver_repo_history` | Type 2 attribute history maintained by AUTO CDC |

The [event staging view](../src/models/staging/stg_gharchive__events.sql) counts a pull request
as merged when its action is `merged` or a historical `closed` event carries a true merge flag.
A closure whose original flag was discarded needs the original file to recover that distinction.
The [fetch](../src/models/staging/stg_gharchive__repo_fetches.sql) and
[history](../src/models/staging/stg_gharchive__repo_history.sql) staging views keep request
outcomes separate from changes in repository attributes.

## Activity and rankings

| Model | One row represents | Purpose |
|---|---|---|
| [`int_events_by_id`](../src/models/intermediate/int_events_by_id.sql) | Event ID | Deduplicate replays and track late arrivals. |
| [`fct_hourly_activity`](../src/models/marts/fct_hourly_activity.sql) | Date, UTC hour and event type | Track events, bots and distinct actors. |
| [`fct_repo_daily_activity`](../src/models/marts/fct_repo_daily_activity.sql) | Repository and date | Count stars, forks, pull requests and other activity. |
| [`rpt_intraday_activity`](../src/models/marts/rpt_intraday_activity.sql) | Elapsed UTC hour today | Keep pending hours separate from confirmed zeroes. |
| [`rpt_trending_repos`](../src/models/marts/rpt_trending_repos.sql) | Ranked repository | Compare stars in the current and preceding weeks. |
| [`rpt_trending_languages`](../src/models/marts/rpt_trending_languages.sql) | Primary language | Group stars across enriched repositories. |
| [`int_daily_ranking_snapshots`](../src/models/intermediate/int_daily_ranking_snapshots.sql) | Observed reporting date | Replace the complete membership for a rerun of that date. |
| [`rpt_repo_rank_history`](../src/models/marts/rpt_repo_rank_history.sql) | Repository and reporting date | Compare consecutive daily ranks and count observed top-20 days. |
| [`rpt_repo_drilldown`](../src/models/marts/rpt_repo_drilldown.sql) | Top-20 repository and date | Show 30 days of activity, coverage and attribute changes. |

## Enrichment and topics

| Model | One row represents | Purpose |
|---|---|---|
| [`int_repo_latest_fetch`](../src/models/intermediate/int_repo_latest_fetch.sql) | Repository | Find the latest fetch result and cache metadata. |
| [`dim_repo`](../src/models/marts/dim_repo.sql) | Repository | Expose the current version of its attributes. |
| [`fct_repo_snapshot_daily`](../src/models/marts/fct_repo_snapshot_daily.sql) | Repository and check date | Carry metrics forward when GitHub returns HTTP 304. |
| [`ops_repo_enrichment_queue`](../src/models/ops/ops_repo_enrichment_queue.sql) | Eligible repository | Prioritise requests within the daily budget. |
| [`rpt_enrichment_budget`](../src/models/marts/rpt_enrichment_budget.sql) | Budget date | Summarise recorded requests and remaining allowance. |
| [`rpt_enrichment_backlog`](../src/models/marts/rpt_enrichment_backlog.sql) | Ranked repository needing metadata | Show queue position and last known outcome. |
| [`int_readme_summaries`](../src/models/intermediate/int_readme_summaries.sql) | Public repository | Supply a short description from a pinned README when GitHub metadata is sparse. |
| [`int_repo_topic_inputs`](../src/models/intermediate/int_repo_topic_inputs.sql) | Ranked repository | Fingerprint its public metadata, taxonomy and classifier version. |
| [`fct_repo_topic_attempts`](../src/models/marts/fct_repo_topic_attempts.sql) | Repository, input hash and UTC attempt date | Store a response for reuse. |
| [`rpt_repo_topics`](../src/models/marts/rpt_repo_topics.sql) | Ranked repository | Expose its evidence source, current topic or pending status. |
| [`rpt_topic_trends`](../src/models/marts/rpt_topic_trends.sql) | Topic and reporting date | Compare a fixed cohort across both weeks. |
| [`int_topic_reference`](../src/models/intermediate/int_topic_reference.sql) | Reference case | Store the expected label and review group for a fixed input. |
| [`rpt_topic_evaluation`](../src/models/marts/rpt_topic_evaluation.sql) | Reference case | Compare the exact input against its latest saved prediction. |

## Coverage and monitoring

| Model | One row represents | Purpose |
|---|---|---|
| [`int_archive_file_loads`](../src/models/intermediate/int_archive_file_loads.sql) | Archive file | Count bronze rows and record when they loaded. |
| [`ops_archive_hours`](../src/models/ops/ops_archive_hours.sql) | Archive hour | Reconcile receipts with bronze counts. |
| [`ops_archive_days`](../src/models/ops/ops_archive_days.sql) | UTC date | Count loaded and confirmed empty hours. |
| [`ops_utc_clock`](../src/models/ops/ops_utc_clock.sql) | Current clock reading | Use the same UTC date and hour across reporting views. |
| [`ops_reporting_window`](../src/models/ops/ops_reporting_window.sql) | Latest complete reporting date | Check both seven-day windows before computing growth. |
| [`ops_worker_scope`](../src/models/ops/ops_worker_scope.sql) | Worker in the current target | Resolve the correct workspace and job. |
| [`ops_worker_runs`](../src/models/ops/ops_worker_runs.sql) | Worker run | Combine timeline slices and identify failed tasks. |
| [`ops_activity_anomalies`](../src/models/ops/ops_activity_anomalies.sql) | Observed hour | Compare activity with the same weekday and hour in earlier weeks. |
| [`ops_compute_daily`](../src/models/ops/ops_compute_daily.sql) | UTC usage date | Report worker and pipeline usage alongside recorded AI attempts. |

## Reproduce a coverage check

```sql
SELECT as_of_date, current_hours, prior_hours, expected_hours,
       current_complete, prior_complete
FROM workspace.gharchive_gold.ops_reporting_window
```

The default window has 168 hours. A gap in the current week suppresses the ranking.
A gap only in the prior week leaves the current ranking available and the comparison blank.
See [Diagnose a refresh](operations.md#diagnose-a-refresh) for the next check.

## Classifying repositories with sparse metadata

The daily queue uses the GitHub description or owner-supplied topics first. When both
are empty, a short summary of a public README can supply context. The summary must match
the available public repository by ID and canonical name. A rename, transfer or loss of
access disables the fallback. The text and the pinned revision are part of the classifier
input, so changing either invalidates that prediction. Repositories without evidence stay
unclassified. No topic is assigned by the summary itself.

The source list in [int_readme_summaries](../src/models/intermediate/int_readme_summaries.sql)
records the source revision for each summary. Review a specific commit before adding a row.
Current sources are [OpenWorker](https://github.com/andrewyng/openworker/blob/0c3de6c0a1be7ff2ca84f753e2286074bd1ff189/README.md),
[MFlashKV](https://github.com/MiniMax-AI/MFlashKV/blob/bb41d635687cb3e2e5ae3ab09d13bcba4e5e1ae8/README.md)
and [OpenUU](https://github.com/onekb/OpenUU/blob/071426bf692d856df6d3a58b9c14827086526403/README.md).

Check coverage by evidence source without running the model.

```sql
select coalesce(input_source, 'No evidence') as evidence, classification_status, count(*) as repos
from workspace.gharchive_gold.rpt_repo_topics
group by input_source, classification_status
order by evidence, classification_status
```

At 25 recorded attempts per UTC day, a stable queue of 74 eligible repositories takes at
least three daily batches. Rankings, metadata and retries can change that estimate.
