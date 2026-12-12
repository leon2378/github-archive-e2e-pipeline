# Set up GitHub Activity Insights

[README](../README.md) · [Data model](data-model.md) · [Dashboard guide](operations.md)

Use [local ingestion](../README.md#run-locally) to inspect a single archive without a workspace.
For the full pipeline, start with the paused development target. All commands below assume
you are in the repository root.

## Local tests

Use Python 3.12 in an activated virtual environment and install Java 17 for Spark.
These are the versions used by [CI](../.github/workflows/ci.yml).

```sh
java -version
python -m pip install -r requirements-dev.txt
python -m ruff check .
python -m ruff format --check .
python -m pytest
```

The silver transformation tests run a local Spark JVM. They cover malformed input, time-zone
offsets, the UTC date boundary and daylight saving changes. The warehouse checks run separately
in GitHub Actions.

## Connect to Databricks

1. Create or open a [Databricks Free Edition](https://www.databricks.com/learn/free-edition) workspace.
   The [bundle](../databricks.yml) looks up the SQL warehouse named `Serverless Starter Warehouse`.
   The [health](operations.md#pipeline-health) and [compute](operations.md#compute-usage-on-free-edition)
   views also need access to the system tables listed in the guide.
2. Install the [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install).
   On Windows, use `winget install Databricks.DatabricksCLI`. Confirm the executable with
   `databricks --version`.
3. Replace the placeholder with the URL of your workspace and sign in.

   ```sh
   databricks auth login --host https://YOUR-WORKSPACE.cloud.databricks.com --profile DEFAULT
   ```

4. For repository enrichment, create a fine-grained GitHub token with read-only access to public
   repositories. Store it in the Databricks secret scope used by the [enrichment job](../src/jobs/enrich_repos.py).
   Create the scope once. The second command prompts for the token.

   ```sh
   databricks secrets create-scope gharchive
   databricks secrets put-secret gharchive github_token
   ```

## Deploy and run in dev

```sh
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run gharchive_daily -t dev
```

Open **Jobs & Pipelines** to inspect the worker and **Dashboards** to find
`[dev] GitHub Activity Insights`. Start with the archive hours in **Pipeline health**.
The default three-hour run checks ingestion. A new dev workspace can have a working pipeline
and an empty leaderboard.

| Data available | Expected result |
|---|---|
| One complete UTC day | The daily job can select active repositories for enrichment. |
| Seven complete days ending on the reporting date | Weekly rankings become available. |
| Fourteen complete days ending on the reporting date | The report can compare both weeks. Percentage growth needs a positive prior count. |

For a longer dev run, override `lookback_hours` when running the daily job in the workspace.
A 48-hour lookback can capture a complete UTC day if the source files are available.
Keep development and production pipeline runs separate on Free Edition.

## Defaults and limits

| Setting | Dev | Prod |
|---|---|---|
| Schedules | Paused | 03:00, 09:00, 15:00 and 21:00 UTC |
| Daily lookback | 3 hours | 48 hours |
| Older gaps retried per daily run | 0 | Up to 24 |
| Recorded GitHub requests against the daily budget | 50 | 1,500 |
| Recorded AI attempts per UTC day | 3 | 25 |
| Landing and pipeline schema | `workspace.gharchive_dev` | `workspace.gharchive` |
| dbt schema | `workspace.gharchive_dev_gold` | `workspace.gharchive_gold` |

The [intraday job](../resources/gharchive_daily.job.yml) passes a 12-hour lookback and
zero older repairs to the queued worker. Only the daily branch refreshes rankings, fetches
metadata and classifies eligible repositories. Set `topic_daily_limit` to zero to pause
classification. Dashboard queries continue to use the saved labels.

## Deploy through GitHub Actions

1. Configure the repository secrets `DATABRICKS_HOST` and `DATABRICKS_TOKEN`. Use the
   workspace URL and a Databricks access token. Keep the GitHub enrichment token in its
   Databricks secret scope.
2. Open a pull request. The [workflow](../.github/workflows/ci.yml) runs the Python checks
   and parses dbt. Eligible changes on trusted branches also build a synthetic dataset in
   a temporary schema and test the dashboard against it.
3. Merging to `main` runs the checks. Changes confined to the root README and Markdown,
   PNG, GIF, MP4 or PDF files under `docs/` skip the warehouse fixture and production deployment.
   Python tests, dbt parsing and bundle validation still run on trusted changes. A mixed
   change, a source file moved into the docs or an unavailable base commit keeps deployment
   enabled. After deployment the workflow runs the published
   [dashboard queries](../tests/verify_dashboard.py) and verifies the
   [ingestion schedules](../tests/verify_ingestion_schedule.py). An empty ranking can be valid.
   A missing view or column fails verification.
4. Open `[prod] GitHub Activity Insights`. If a refresh reports `SUCCESS_WITH_FAILURES`,
   inspect the worker tasks using the [recovery guide](operations.md#diagnose-a-refresh).

If a deployment would delete or recreate resources, inspect `databricks bundle plan -t prod`
before applying any changes. Resolve unexpected replacements in the bundle first.

### What the warehouse fixture checks

The [fixture](../src/macros/ci_fixture.sql) spans 339 hourly slots and initially omits one.
The current week can still rank repositories, but the incomplete prior week leaves growth
blank. The repair adds one new event and one replay. The resulting report has 339 unique
events and 0% star growth. The checks also exercise metadata updates, cached classifications,
input changes, unusual activity and usage corrections. CI removes its temporary schema afterwards.

## Backfill missing hours

Use **Backfill preview** to find the first missing UTC hour and the exclusive end.
In GitHub Actions, open [Manual backfill](../.github/workflows/backfill.yml), choose
**Run workflow** and enter both values. For one hour, use `2026-09-01T00` through
`2026-09-01T01`. This workflow writes to the **production** landing volume.

The next scheduled refresh processes landed files. The daily run updates rankings.
Check **Pipeline health** again before submitting another range.

## Optional local dbt run

Start after the dev pipeline has created its source tables. In an activated Python
environment, install the dbt dependencies. The [profile](../dbt_profiles/profiles.yml)
reads the workspace hostname without `https://`, an access token and a warehouse ID.
Supply `DBT_ACCESS_TOKEN` through your environment or secret manager.

```powershell
python -m pip install -r requirements-dbt.txt
$env:DBT_HOST = "<your-workspace>.cloud.databricks.com"
$env:DBT_WAREHOUSE_ID = "<warehouse-id>"
dbt deps --profiles-dir dbt_profiles --target dev
dbt build --profiles-dir dbt_profiles --target dev
```

## Update the dashboard definition

Edit the dev dashboard first. Commit or save any local dashboard edits before exporting,
because `--force` can overwrite the local definition.

```sh
databricks bundle generate dashboard --resource gharchive_insights -t dev --force
```

Review changes to the [dashboard JSON](../src/dashboards/gharchive_insights.lvdash.json) before opening a
pull request. The [dashboard resource](../resources/gharchive.dashboard.yml) sets the target
catalog and gold schema, so its SQL can use unqualified table names.
