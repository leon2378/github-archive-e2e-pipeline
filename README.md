# GitHub Activity Insights

[![CI/CD](https://github.com/leon2378/github-archive-e2e-pipeline/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/leon2378/github-archive-e2e-pipeline/actions/workflows/ci.yml)

Track which GitHub repositories are gaining stars, compare activity by AI topic and spot unusual changes in hourly traffic. This pipeline refreshes [GH Archive](https://www.gharchive.org/) data every six hours on **Databricks Free Edition** using PySpark, Delta Lake and dbt.

[**Watch the 45-second demo**](docs/demo.md) · [Dashboard PDF](docs/dashboard-production.pdf) · [Explore all 10 pages](docs/operations.md) · [Run locally](#run-locally) · [Deploy to Databricks](docs/setup.md)

[![GitHub Activity Insights overview with human and bot activity by day and the five leading repositories by weekly stars](docs/images/production-overview.png)](docs/dashboard-production.pdf)

*This [10-page preview](docs/dashboard-production.pdf) uses production results from 12 December 2026. The weekly rankings end on 11 December. Intraday activity covers the first eight hours of 12 December UTC.*

## How the rankings work

A missing file can look like zero activity. The pipeline checks archive receipts against the rows loaded for each UTC hour before publishing a ranking.

| Available data | What the dashboard shows |
|---|---|
| A partial UTC day | [Hourly activity](src/models/marts/rpt_intraday_activity.sql) with pending hours left blank. A confirmed empty hour shows zero. |
| Seven complete UTC days (168 hours) | The [top 100 repositories](src/models/marts/rpt_trending_repos.sql) by stars received over seven days. Forks break ties. |
| Two complete seven-day windows | Week-over-week star changes for the same repositories. Percentage growth stays blank when the prior count is zero. |

The leaderboard counts GitHub `WatchEvent` records over each window. Repository IDs keep the history connected across renames and transfers.

[Repository drill-down](docs/images/production-repo.png) · [Activity heatmap](docs/images/production-heatmap.png) · [Enrichment budget](docs/images/production-budget.png)

## Architecture

```mermaid
flowchart TD
    A["GH Archive"] --> B["Hourly files and receipts"]
    B --> C["Lakeflow · Bronze and silver tables"]
    C --> D["dbt · Activity and rankings"]
    D --> E["Unity Catalog measures"]
    D --> F["Repository enrichment queue"]
    G["GitHub REST API"] --> H["Metadata history and AI topics"]
    F --> H
    B --> I["Coverage and anomaly checks"]
    D --> I
    E --> J["GitHub Activity Insights"]
    H --> J
    I --> J
    K["Job runs and compute usage"] --> J
```

The [daily and intraday jobs](resources/gharchive_daily.job.yml) share one queued worker and one serverless SQL warehouse.

| Refresh | UTC schedule | Work performed |
|---|---|---|
| Daily | 03:00 | Check the last 48 hours, retry up to 24 older gaps, rebuild rankings, enrich metadata and classify eligible repositories. |
| Intraday | 09:00, 15:00, 21:00 | Recheck the last 12 hours, refresh activity and archive coverage, then update the dashboard. |

- The [Topic trends](docs/images/production-topics.png) page compares weekly stars for the same group of classified repositories. The daily job caches labels across nine topics and limits production to 25 recorded attempts per UTC day. [Reviewed examples](docs/topic-review.md) show how the predictions are checked.
- [Pipeline health](docs/images/production-health.png) reports task failures and compares each hour with the same weekday and time in prior weeks. Missing archives stay out of the baseline.
- [Compute usage](docs/images/production-compute.png) tracks Databricks units (DBUs) per million rows loaded by the worker and pipeline. The USD column illustrates paid-tier list prices. Free Edition costs $0.

[Design decisions](docs/design.md) · [Data model and example SQL](docs/data-model.md) · [Lakeflow graph](docs/images/pipeline_graph.png)

## Run locally

Try one hour of ingestion with Python 3.12 and internet access. This example writes to disk and needs no Databricks account.

```sh
git clone https://github.com/leon2378/github-archive-e2e-pipeline.git
cd github-archive-e2e-pipeline
python -m venv .venv
```

Activate the environment with `source .venv/bin/activate` on macOS or Linux, or `.\.venv\Scripts\Activate.ps1` in Windows PowerShell. Then run the following from the repository root.

```sh
python -m pip install -r requirements.txt
python -m ingestion.gharchive --start 2026-09-01T00 --end 2026-09-01T01 --output-dir data
```

Look for `data/events/2026-09-01/2026-09-01-0.json.gz`. The end hour is exclusive. Run the same command again to see the existing archive skipped.

## Getting started

| Goal | Start here |
|---|---|
| Follow the weekly leader from archive files to topic trends | [Captioned walkthrough](docs/demo.md) · [Download MP4](https://github.com/leon2378/github-archive-e2e-pipeline/raw/refs/heads/main/docs/github-activity-insights.mp4) |
| Run tests or deploy a dev workspace | [Setup and deployment](docs/setup.md) |
| Understand a failed refresh or a missing ranking | [Dashboard and troubleshooting guide](docs/operations.md) |
| Inspect the pipeline code | [Ingestion](ingestion/) · [Lakeflow transformations](src/gharchive_etl/transformations/) · [dbt models](src/models/) · [Dashboard JSON](src/dashboards/gharchive_insights.lvdash.json) |
| Trace a repair and a metadata change | [Sample walkthrough](docs/dashboard-preview.pdf) · [Test data](src/macros/ci_fixture.sql) |

## Verification

[GitHub Actions](https://github.com/leon2378/github-archive-e2e-pipeline/actions/workflows/ci.yml) runs Python tests, validates the bundle and checks the dbt project. [Documentation-only changes](docs/setup.md#deploy-through-github-actions) keep those checks and skip production deployment. The [warehouse tests](tests/verify_dashboard.py) replay a missing hour with a duplicate event and check that changing a repository description invalidates its cached topic.

The [release checks](https://github.com/leon2378/github-archive-e2e-pipeline/actions/runs/48968621179) cover **74 Python tests**, **29 datasets across 10 published pages** and all four refresh times.

[Earlier measurements](https://github.com/leon2378/github-archive-e2e-pipeline/blob/65c728c538f86b4d7716908eda47201754a79c29/README.md#earlier-production-measurements) · [Archived dashboard results](https://github.com/leon2378/github-archive-e2e-pipeline/blob/65c728c538f86b4d7716908eda47201754a79c29/README.md#archived-dashboard-preview--12-december-2026)
