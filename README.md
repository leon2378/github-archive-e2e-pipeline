# GitHub Archive: End-to-End Data Pipeline

[![CI/CD](https://github.com/leon2378/github-archive-e2e-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/leon2378/github-archive-e2e-pipeline/actions/workflows/ci.yml)

This project turns public [GH Archive](https://www.gharchive.org) events into a weekly
repository leaderboard. It tracks activity every six hours, links repository renames to
their history and groups trending projects by AI topic.

Built on **Databricks Free Edition** with Python, PySpark, Delta Lake, dbt and GitHub Actions.
One serverless SQL warehouse serves **29 datasets across 10 dashboard pages**.

[Production preview](docs/dashboard-production.pdf) · [Dashboard guide](docs/operations.md) · [Architecture](#architecture) · [Run the project](#getting-started) · [Design decisions](docs/design.md)

## What the code demonstrates

| Capability | How to verify it |
|---|---|
| Scheduled ingestion | The [Lakeflow job](resources/gharchive_daily.job.yml) sends daily and intraday refreshes to one queued worker. |
| Late data recovery | The [warehouse fixture](src/macros/ci_fixture.sql) replays a missing hour and a duplicate ID. [Dashboard checks](tests/verify_dashboard.py) verify that the gap disappears. |
| Anomaly detection | A [dbt test](src/models/ops/_anomalies.yml) separates a confirmed zero from a missing archive and checks outliers against matching weekday hours. |
| AI evaluation | The [reference set](src/models/intermediate/int_topic_reference.sql) covers nine categories. [Tests](src/models/marts/_topic_evaluation.yml) reject stale inputs and invalid labels. |
| Release checks | [GitHub Actions](https://github.com/leon2378/github-archive-e2e-pipeline/actions/runs/48938415401) passed **61 Python tests**, checked the 29 dashboard datasets and verified the refresh schedule. |

## Archived dashboard preview · 12 December 2026

[Seven-page production preview (PDF)](docs/dashboard-production.pdf) · [AI topics](docs/images/production-topics.png) · [Repo drill-down](docs/images/production-repo.png) · [Activity heatmap](docs/images/production-heatmap.png)

![Overview of 37,652,820 recorded events, daily activity for 30 complete days and the five leading repositories by weekly stars](docs/images/production-overview.png)

This static preview uses results from the production dashboard queries at **02:02 UTC on
12 December 2026**. The totals cover all recorded dates, including partial days. The daily chart
covers **5,003,910 events across 720 hours** from 11 November to 10 December. The current UTC
day was awaiting its first refresh, so the intraday page shows pending counts as dashes.

| What the dashboard tracks | Result at capture |
|---|---|
| Weekly ranking | Both 4–10 December and 27 November–3 December had 168 of 168 hours. `stablyai/orca` led with 168 stars, down 2.9% from 173. |
| AI topics | The first saved label was **AI and machine learning** for `stablyai/orca`. Of the other 99 ranked repositories, 96 were queued and 3 needed more metadata. The daily job allows 25 classification attempts. |
| Activity heatmap | Saturday at 14:00 UTC was the busiest hour, averaging 19,133 events across four Saturdays. |

The [checks for this earlier release](https://github.com/leon2378/github-archive-e2e-pipeline/actions/runs/48915784291) passed 61 Python tests,
ran all 19 datasets across seven dashboard pages and verified the four daily refresh times.

<details>
<summary>10 December 2026 dashboard screenshots and earlier results</summary>

![Published overview showing activity totals, the 8 December reporting date and 168 of 168 hours in both ranking windows](docs/images/dashboard.png)

*Published GitHub Activity Insights dashboard, reporting through 8 December 2026 UTC.
The overview KPIs cover all recorded activity. The table below covers the 30 complete days through 8 December.
[Six-page dashboard snapshot from 10 December (PDF)](docs/dashboard.pdf)*

From 9 November through 8 December 2026 UTC, the pipeline recorded **4,930,147 distinct events**
across **1,541,170 active repositories**. The November backfill restored 360 archive hours in five
72-hour batches, then rebuilt the reports and refreshed the published dashboard. [Backfill run](https://github.com/leon2378/github-archive-e2e-pipeline/actions/runs/48445643995)

| Production measure | Verified result |
|---|---|
| 30-day archive coverage | 720 of 720 hours across 30 complete UTC days |
| Weekly ranking coverage | 168 of 168 hours for 2–8 December and 168 of 168 for 25 November–1 December |
| Trending repositories | 100 ranked, 88 with a defined week-over-week growth rate. `stablyai/orca` led with 167 stars in the current week. |
| Repo drill-down | 600 complete daily activity rows across the 20 displayed repositories |
| Release checks | 52 Python tests passed. The deployment ran all 17 published SQL datasets across six pages. [Production run](https://github.com/leon2378/github-archive-e2e-pipeline/actions/runs/48447122293) |

The Repo drill-down follows a repository ID across renames and rank changes. For example,
`larpcity/larp` ranked third with 104 stars and 9 forks in the seven-day window. Its activity
table shows how many archive hours contributed to each daily value.

![Repo drill-down showing the weekly summary and daily activity for larpcity/larp](docs/images/repo-drilldown.png)

</details>

## Architecture

```mermaid
flowchart TD
    A["GH Archive"] --> B["Hourly files and receipts"]
    B --> C["Lakeflow bronze and silver tables"]
    C --> D["Deduplicated hourly and daily facts"]
    D --> E["Unity Catalog measures"]
    D --> F["Weekly rankings"]
    F --> G["Metadata queue"]
    H["GitHub REST API"] --> I["Repository history"]
    G --> I
    I --> J["Cached AI topics"]
    F --> J
    B --> K["Coverage and anomaly checks"]
    D --> K
    L["Job and usage records"] --> M["Health and compute views"]
    K --> M
    E --> N["GitHub Activity Insights"]
    M --> N
    J --> N
```

The 03:00 UTC run handles older repairs, ranks repositories, refreshes metadata and classifies
eligible projects. At 09:00, 15:00 and 21:00 UTC the same queued worker refreshes activity.
This keeps writes in sequence and avoids repeating the daily AI workload.

[Lakeflow graph](docs/images/pipeline_graph.png) · [Refresh troubleshooting](docs/operations.md#diagnose-a-refresh) · [Earlier production measurements](#earlier-production-measurements)

## Tech stack

| Layer | Tool |
|---|---|
| Ingestion | Python 3.12, httpx, orjson, Databricks SDK, run as **Lakeflow Job** tasks on serverless; **GitHub REST API** with conditional requests |
| Storage | **Unity Catalog** volume (landing) + **Delta Lake** tables with liquid clustering |
| Processing | **Auto Loader** + **Lakeflow Spark Declarative Pipelines** (PySpark, serverless), **AUTO CDC** for SCD Type 2 |
| Data quality | Pipeline **expectations**, **dbt** data and singular tests, dbt **unit tests**, source freshness |
| Transformation | **dbt** (dbt-databricks) on a serverless SQL warehouse |
| Orchestration | **Lakeflow Jobs** refreshes archive activity every six hours and enriches the daily rankings at 03:00 UTC |
| Infra as code / CI/CD | **Declarative Automation Bundles** (formerly Asset Bundles) + GitHub Actions |
| Classification | Databricks **`ai_classify`** assigns a topic to eligible trending repositories. Delta Lake stores the results. |
| Serving | A **Unity Catalog metric view** supplies shared activity measures to the **AI/BI dashboard**. **Genie** answers questions about the gold tables. |
| Monitoring | Lakeflow run history, archive coverage, weekly anomaly detection and compute usage |
| Tooling | venv or conda, pip, **ruff**, **pytest** |

## Earlier production measurements

<details>
<summary>Historical performance and coverage reports</summary>

Measured in production, Sep 23 – Oct 2, 2026:

| | |
|---|---|
| Events processed | 18.8M in total: 5.37M in the initial 3-day backfill (Sep 23–25), then 1.3M–3M a day (the low day was a temporary dip in GH Archive's own data, see [The data](#the-data)) |
| Daily run time | ~9 minutes end to end on serverless (8.7–9.1 min across the first 4 nightly runs): ingestion (1.4 min) and enrichment (4 min) in parallel, then the pipeline (2 min) and dbt (3 min) |
| Landed data volume | −55% from payload slimming at ingestion |
| Data quality | 47 malformed events dropped by expectations, 70 event IDs that GH Archive repeats flagged by dbt, 0 rescued rows |
| Repo enrichment | 836 repos fetched from the GitHub API in one run (835 found, 1 deleted), within the token's hourly limit |
| Enrichment coverage | 91–95 of the top 100 trending repos have metadata; repos that start trending are filled in on the next run |
| History tracking | 26 changes captured by the SCD Type 2 table in its first week, including a rename (`godseye` → `pip-scout`), an ownership transfer, a repo being archived, TypeScript → Rust language switches and license changes |
| Test coverage | 29 pytest tests, 40 dbt data tests, 5 dbt unit tests, source freshness checks |
| Deployment | Every push to `main` is linted, tested, validated and deployed by CI |

<details>
<summary>2 December 2026 snapshot, before the November backfills</summary>

Scheduled run `769734753077125` of `[prod] gharchive_daily` succeeded. It started at
03:00:03.428 UTC and finished at 03:12:13.950 UTC, for an elapsed time of **12m 10.522s**.

| Task | First-attempt result | Elapsed |
|---|---|---:|
| `ingest_gharchive` | Succeeded | 36.190s |
| `enrich_repos` | Succeeded | 7m 56.117s |
| `refresh_pipeline` | Succeeded | 1m 21.982s |
| `dbt_build` | Succeeded | 2m 51.210s |

After `dbt_build`, `workspace.gharchive_gold.ops_reporting_window` reported an
`as_of_date` of `2026-12-01`, the latest complete UTC day.

| Seven-day window (UTC, inclusive) | Complete hours |
|---|---:|
| Current · 25 November–1 December | 93 / 168 |
| Prior · 18–24 November | 0 / 168 |

The archive audit had no entries for 243 hours from 18 November 00:00 through
28 November 02:00 UTC. With the current window incomplete, `rpt_trending_repos`
returned **0 ranked rows** and published **0 star-growth values**.

At run completion, `ops_archive_hours` showed **0 overdue `missing` hours** and
**0 overdue `landed` hours** under the 36-hour rule. The only hour still marked
`missing` was 2 December 02:00 UTC. The latest loaded archive, 01:00 UTC, had 3,022 bronze
rows. In `fct_hourly_activity`, the latest event hour was also 01:00 UTC, with
**2,959 events**.

</details>

</details>

## The data

Measured by this pipeline on 3 days of production data (Sep 23–25, 2026, 72 hours):

| | |
|---|---|
| Events | 35K–108K per hour depending on time of day (avg 75K), 1.5–2.1M per day |
| Mix | PushEvent 79%, CreateEvent 11%, DeleteEvent 3%, PullRequestEvent 2%, everything else ~4% |
| Stars (WatchEvent) | ~250/hour (~6K/day): a sparse signal, so trending ties are broken by forks |
| Bots | 18% of all events, 34% of PR events and 54% of issue comments |
| Size | −55% after slimming (110.5 MB raw → 50.2 MB, measured on 8 sample hours) |
| Duplicates | 3 repeated event IDs in 5.37M events, flagged by the dbt `unique` test |

Daily volume swings widely even on normal days: from 1.48M events on Thursday Sep 24 to 2.96M on
Sunday Sep 27. A few more weeks of history will show whether there's a weekly pattern.

**A temporary dip upstream (Sep 29 – Oct 1).** For about 30 hours, from 19:00 UTC on Sep 29 to
around 01:00 UTC on Oct 1, GH Archive's own hourly files carried roughly 40% fewer events (54K an
hour on average, against 92K before), so Sep 30 came in at 1.26M. Push events fell from about 80%
of the mix to 64%, while pull request events rose from about 2% to 9%. Volume was back to normal
on Oct 1 (2.07M). No data was lost in the pipeline: GH Archive's published files for those hours
contain exactly the events it loaded (for example 51,393 for 18:00 UTC on Sep 30).

From the first repo enrichment run (Sep 26, 2026, 835 repos):

| | |
|---|---|
| Trending languages | Python 33% and TypeScript 26% of trending-window stars; Rust, JavaScript and Go ~7–8% each |
| New repos | 20 of the top 100 trending repos are under 30 days old; #1 is 8 days old with 25K stars |
| Repo metadata | 16 distinct licenses, 6.2 topics per repo on average, 2% with no primary language |

Since GitHub's 2025 Events API changes, pushes no longer list their commits and pull request
merges arrive as `action = 'merged'`. Historical backfills can instead contain a `closed` action
with `pull_request.merged = true`. Ingestion keeps that boolean alongside the original action,
and the daily activity model counts both formats. Previously slimmed closures without the flag
need the original archive file to distinguish a merge from an ordinary close.

## Data model

| Table | Layer | Grain | Built by |
|---|---|---|---|
| `bronze_events` | bronze | one row per event, as landed | Auto Loader streaming table |
| `silver_events` | silver | one row per event, typed + validated | streaming table with expectations |
| `bronze_repos` | bronze | one row per GitHub API fetch attempt, as landed | Auto Loader streaming table |
| `silver_repo_fetches` | silver | one row per fetch attempt: outcome, ETag, metrics | streaming table with expectations |
| `silver_repo_history` | silver | one row per repo version (SCD Type 2) | `AUTO CDC` |
| `stg_gharchive__*` | staging | same as the silver table | dbt views |
| `int_events_by_id` | intermediate | one row per distinct event ID | dbt incremental (merge) |
| `int_repo_latest_fetch` | intermediate | repo: last check, ETag, availability, metrics | dbt view |
| `dim_repo` | gold | repo (current version) | dbt table |
| `fct_repo_daily_activity` | gold | repo × day | dbt incremental (merge) |
| `metric_repo_activity` | gold | measures by UTC date and repository ID | Unity Catalog metric view |
| `fct_hourly_activity` | gold | day × hour × event type | dbt incremental (merge) |
| `fct_repo_snapshot_daily` | gold | repo × day (periodic snapshot) | dbt table |
| `rpt_trending_repos` | gold | one row per trending repo | dbt table |
| `rpt_trending_languages` | gold | language | dbt table |
| `rpt_repo_topics` | gold | current trending repository, AI topic and status | dbt view |
| `fct_repo_topic_attempts` | gold | repository, classification input and UTC attempt date | dbt incremental (merge) |
| `rpt_topic_trends` | gold | report date and current topic | dbt view |
| `int_topic_reference` | intermediate | fixed reference input | dbt view |
| `rpt_topic_evaluation` | gold | reference and saved prediction | dbt view |
| `ops_worker_scope` | ops | active worker for the warehouse and target | dbt view |
| `ops_worker_runs` | ops | worker run across all timeline slices | dbt view |
| `ops_archive_hours` | ops | requested or loaded UTC hour | dbt table |
| `ops_activity_anomalies` | ops | observed hour and weekly baseline | dbt view |
| `ops_compute_daily` | ops | UTC day of usage and AI attempts | dbt view |
| `ops_repo_enrichment_queue` | ops | repository eligible for the current run’s API fetch | dbt table |

Bronze and silver live in `workspace.gharchive`; dbt writes gold to `workspace.gharchive_gold`.
The dev target uses `gharchive_dev` and `gharchive_dev_gold`.

The overview KPIs and daily pull-request chart query `metric_repo_activity`. Its active
repository count deduplicates IDs across the selected dates. Bot share divides the total
number of bot events by all events in the selection. For example, this query returns weekly
stars and active repositories:

```sql
SELECT date_trunc('WEEK', event_date) AS week,
       MEASURE(stars) AS stars, MEASURE(active_repos) AS active_repos
FROM workspace.gharchive_gold.metric_repo_activity
GROUP BY date_trunc('WEEK', event_date)
ORDER BY week;
```

## Repository layout

```
databricks.yml                  bundle root: variables, dev/prod targets
resources/                      schema + volume, pipeline, job and dashboard definitions
ingestion/gharchive.py          extract: GH Archive -> slim -> UC volume (idempotent)
ingestion/github_repos.py       enrich: GitHub REST API -> UC volume, driven by the dbt queue
ingestion/sinks.py              shared landing targets (UC volume, or a local folder)
src/jobs/                       Lakeflow Job task wrappers that run the two ingestion scripts
src/gharchive_etl/              Lakeflow pipeline: events and repos, bronze -> silver (+ SCD2)
src/models/                     dbt: staging, intermediate, gold marts, ops queue (+ unit tests)
src/tests/                      dbt singular tests (repo history integrity)
src/macros/                     dbt macro for late-arriving-data-safe incremental models
src/dashboards/                 AI/BI dashboard definition (deployed per target)
dbt_project.yml, packages.yml   dbt project config (package-lock.yml pins dbt_utils)
dbt_profiles/profiles.yml       dbt connection profiles (job + local)
tests/                          ingestion, silver Spark transforms and dashboard checks
requirements*.txt               Python dependencies (runtime, dev, local dbt)
docs/                           operations, design, measurements and dashboard previews
.github/workflows/              ci.yml (lint/test/validate/deploy), backfill.yml (manual backfills)
```

## Getting started

### 1. One-time setup

1. Create a free account at [Databricks Free Edition](https://www.databricks.com/learn/free-edition).
2. Create a Databricks personal access token for GitHub Actions (CI/CD): **Settings → Developer →
   Access tokens**. Copy it right away. Databricks shows it only once.
3. Install Databricks CLI 0.248 or newer for the dashboard task. On macOS, use Homebrew. On Linux,
   use the Databricks CLI installer. On Windows, use the command below.
   ```powershell
   winget install Databricks.DatabricksCLI
   ```
4. Authenticate the CLI (use your workspace URL):
   ```powershell
   databricks auth login --host https://<your-workspace>.cloud.databricks.com --profile DEFAULT
   ```
5. Create a read-only GitHub token for repo enrichment. On GitHub, go to **Settings → Developer
   settings → Personal access tokens → Fine-grained tokens → Generate new token**, choose
   **Public repositories (read-only)** and add no permissions. Store it in a Databricks secret
   scope; the second command prompts for the token, so it never ends up in your shell history:
   ```powershell
   databricks secrets create-scope gharchive
   databricks secrets put-secret gharchive github_token
   ```
   Pasting into that hidden prompt can pick up an invisible character (it happened here: a
   NUL). The job strips control characters and whitespace from the token, so it still works.
6. Create a Python environment and install dependencies, with **either** venv:
   ```powershell
   python -m venv .venv
   .venv\Scripts\Activate.ps1          # macOS/Linux: source .venv/bin/activate
   pip install -r requirements-dev.txt
   ```
   **or** conda:
   ```powershell
   conda create -n gharchive python=3.12 -y
   conda activate gharchive
   pip install -r requirements-dev.txt
   ```
7. Install Java 17 or 21 and check that `java -version` works in the same shell. Run `pytest`
   and `ruff check .`. The silver-event tests start a local Spark JVM and exercise malformed
   inputs, numeric time-zone offsets, UTC midnight and the daylight-saving transition.

### 2. Deploy and run in dev

```powershell
# Create the dev schema, landing volume, pipeline and job
databricks bundle deploy -t dev

# Run the daily job with a 3-hour ingestion lookback and a 50-request enrichment budget.
databricks bundle run gharchive_daily -t dev
```

The enrichment queue needs one complete UTC day of input. For a fresh dev workspace, set
`BUNDLE_VAR_ingest_lookback_hours=48` for the initial job runs if quota permits, or backfill a
complete day into the dev landing volume. The first complete day builds the most-active queue
and the same job processes it. A full seven-day window is needed to rank trending repositories.
The default three-hour dev run is an ingestion smoke test.

Want to see the ingestion without Databricks? Write to a local folder instead:
`python -m ingestion.gharchive --start 2026-09-01T00 --end 2026-09-01T01 --output-dir data`

### 3. Go to production with GitHub Actions

1. Push this repo to GitHub (public repos get unlimited Actions minutes).
2. Add repository secrets `DATABRICKS_HOST` (your workspace URL) and `DATABRICKS_TOKEN`.
3. Open a pull request. CI lints Python, runs pytest and parses the dbt project. SQL changes on
   trusted branches also run a dbt build in a temporary Unity Catalog schema on the starter
   warehouse. A push to `main` deploys the production bundle after the required checks pass.
   After deployment, CI checks that the published dashboard has the release's pages, datasets
   and page-to-dataset references. It runs each saved query once on the published warehouse
   against the production gold schema, including the repository and reporting-date parameters.
   A missing view or column fails the workflow. An empty ranking or backlog is a valid result.
4. At 03:00 UTC, the production job ingests archive hours, refreshes the Lakeflow pipeline and
   builds the rankings. It then fetches repository metadata, processes the landed records,
   classifies eligible repositories and refreshes the published dashboard. At 09:00, 15:00
   and 21:00 UTC, `gharchive_intraday` calls the same job with a 12-hour lookback. These
   runs update the archive ledger, hourly activity, overview facts and dashboard. The daily
   run handles older archive repairs, rankings, GitHub API requests and AI inference.
   Both schedules share one queued worker to serialize
   writes to the landing volume, pipeline and gold tables. Dev schedules are paused.
   Check the task outcomes if Lakeflow reports `SUCCESS_WITH_FAILURES`. The pipeline can
   process files that landed successfully even when another hour failed to download.
5. To backfill history, open **Manual backfill** in the Actions tab, click **Run workflow**, and
   enter a `start`/`end` range in UTC. The start is inclusive and the end is exclusive.
   The next scheduled refresh processes the files. The daily job updates the rankings.
6. If a change deletes or recreates a resource (for example, renaming one), CI stops at
   **Deploy to prod** instead of applying it. Review the plan, apply it yourself, then re-run the
   failed job in the Actions tab:
   ```powershell
   databricks bundle plan -t prod
   databricks bundle deploy -t prod --auto-approve
   ```

The warehouse check creates 339 synthetic archive hours. One historical hour is initially
missing, so the dashboard can rank the 168-hour current window and leaves growth blank. CI then
backfills the missing hour with one new event and one replay. The expected result is 339 unique
events and 0% star growth across two complete windows. The check also upgrades legacy activity
tables and exercises same-day enrichment. It verifies that a newly ranked repository enters the
queue, then appears with its language and history after the metadata refresh updates the same
reporting date. The enrichment budget and backlog reflect the new fetch. CI checks that a repeat
classification reuses its result and a changed description hides the old topic when the budget
is exhausted. It removes the temporary schema when the checks finish.

### 4. The dashboard

[Seven-page sample walkthrough (PDF)](docs/dashboard-preview.pdf)

[All ten dashboard pages and worked examples](docs/operations.md)

The walkthrough follows `demo/repo` through a missing archive, a ranking change and a metadata
refresh. It also shows how the classifier handles changed input and how the heatmap treats
incomplete days. The examples use the public warehouse fixtures and dashboard checks.
[Sample data](src/macros/ci_fixture.sql) · [Dashboard checks](tests/verify_dashboard.py)

The **GitHub Activity Insights** AI/BI dashboard is deployed with the bundle, like the pipeline
and job. Find it under **Dashboards** as `[dev] GitHub Activity Insights` or
`[prod] GitHub Activity Insights`. The **Overview** page includes the following charts and measures.

- KPIs: events, active repos, stars, PRs merged, releases, and bot share
- the top 20 trending repos coloured by language, next to the trending languages
- breakout new repos: trending repos created in the last 30 days, with their total stars
- activity by hour of day split into human vs bot
- events per day (human vs bot) and pull requests opened vs merged per day
- the repos merging the most PRs, with how automated each one is

The dashboard shows the latest complete UTC date and the observed source hours in each trending
window. The hourly charts, daily charts and most-active enrichment list use complete archive days.
Rankings appear once the current seven-day window is complete. Growth appears once the previous
seven days are complete as well. A day with three hours at the nightly cutoff cannot depress the
weekly growth rate.

**Today so far (UTC)** shows hourly event counts, bot share, archive status and the most recent
loaded source hour. Pending hours have blank counts. A completed archive with zero events shows 0.

**Activity heatmap** shows the average number of GitHub events for each weekday and hour. The
date-range picker narrows the latest 30 complete UTC days. Each observed day contributes once
to its weekday’s average, including hours with zero events. Incomplete dates are excluded.

**Backfill preview** groups both comparison windows into contiguous UTC ranges for a selected date. Copy the start and exclusive end of a missing or unaudited range into **Manual backfill**. Landed ranges point to pipeline processing.

**Ranking history** records the ranking on each reporting date the job observes. A rerun replaces
that date’s membership and preserves earlier snapshots. Movement and new top-20 entries compare
with the previous UTC date when a complete snapshot exists. Days in the top 20 count observed dates.

**Enrichment budget** shows recorded requests against the UTC daily cap, free 304 responses and
trending repos still waiting for metadata. Usage follows the ingestion receipt directory, including
runs crossing midnight. Transient HTTP retries have no receipt and are outside this count.

The **AI topics for trending repositories** table on the same page shows a single inferred topic
per repository. After the daily metadata refresh, Databricks `ai_classify` uses the public
description, GitHub topics, repository name and language to choose among nine categories.
A repository with no description or GitHub topics is marked as having insufficient metadata.
The job reuses a successful result while its input, taxonomy and classifier version match.
Changed input returns the repository to the queue. An unsuccessful response can be retried
on a later UTC date. `topic_daily_limit` defaults to 25 recorded attempts in production and
three in dev. Set it to zero to pause inference. When a production deployment first creates the
cache, it classifies at most one eligible repository within that budget. Dashboard queries read
stored results.

To open **Repo drill-down**, right-click a repository bar on **Overview** and choose **Drill to →
Repo drill-down**, or pick a repository on the page. The timeline shows stars, forks, pull requests
and bot share for the 30 UTC dates ending on the report, plus recorded name, owner and language changes
across the available metadata history. Repository IDs connect activity across renames and transfers.
New links include the repository ID. Earlier rank-and-name links use ranking history to identify
the repository when the recorded identity is unambiguous. Both show the current top-20 report.
The PR leaderboard also groups by repository ID and displays the latest observed name.

The dashboard is defined in `src/dashboards/gharchive_insights.lvdash.json`. Its queries use
unqualified table names, and `dataset_schema` in `resources/gharchive.dashboard.yml` points them at
the right gold schema for each target. To change it, edit the dev dashboard in the UI, then pull
the changes back into the repo:

```powershell
databricks bundle generate dashboard --resource gharchive_insights --force
```

Every published dashboard also has **Ask Genie**, so viewers can ask questions in plain English,
like "which repos merged the most pull requests this week?"

### Running dbt locally (optional)

```powershell
pip install -r requirements-dbt.txt
$env:DBT_HOST = "<your-workspace>.cloud.databricks.com"
$env:DBT_ACCESS_TOKEN = "<your token>"
$env:DBT_WAREHOUSE_ID = "<warehouse id from SQL Warehouses → Connection details>"
dbt deps --profiles-dir dbt_profiles
dbt build --profiles-dir dbt_profiles
```

## Running on Databricks Free Edition

This project runs within the [Free Edition limits](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations).

- **Serverless only, with daily compute quotas.** Backfills run a few days at a time.
- **One SQL warehouse** (the 2X-Small "Serverless Starter Warehouse"), shared by dbt and the
  dashboard.
- **One active pipeline per pipeline type,** so the dev and prod pipelines can't run at the same
  time.
- **Outbound internet limited to trusted domains.** GH Archive, the GitHub API and PyPI are all
  on the list (tested from serverless compute), so extraction runs inside the Lakeflow Job.
