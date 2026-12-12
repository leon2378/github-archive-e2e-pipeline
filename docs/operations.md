# Operating GitHub Activity Insights

[Project overview](../README.md) · [Setup](setup.md) · [Data model](data-model.md) · [Dashboard definition](../src/dashboards/gharchive_insights.lvdash.json) · [Warehouse checks](../tests/verify_dashboard.py)

The [10-page production preview](dashboard-production.pdf) shows results from 12 December 2026.
The table links to one image per page, rendered from the production queries. Activity and health reflect
the 09:00 UTC refresh. Topic coverage includes the subsequent review of missing metadata.

## Which page answers my question?

| Question | Dashboard page | What to check |
|---|---|---|
| How busy is GitHub? | [Overview](images/production-overview.png) | All recorded activity, with the ranking cutoff shown separately |
| What arrived today? | [Today so far (UTC)](images/production-today.png) | Completed and pending hours |
| Which hours need attention? | [Backfill preview](images/production-backfill.png) | Contiguous ranges and the exclusive end of each range |
| Which repos moved? | [Ranking history](images/production-ranking.png) | Consecutive UTC dates, matched by repository ID |
| Where did the API budget go? | [Enrichment budget](images/production-budget.png) | Recorded usage, conditional responses and pending metadata |
| Did a rename change the numbers? | [Repo drill-down](images/production-repo.png) | Daily activity and attribute history for one ID |
| When does activity peak? | [Activity heatmap](images/production-heatmap.png) | Average events by weekday and UTC hour on complete dates |
| Did the last run work? | [Pipeline health](images/production-health.png) | Failed tasks, archive delay, unresolved hours and abnormal volume |
| Which topics gained stars? | [Topic trends](images/production-topics.png) | Comparable weekly totals, coverage and prediction quality |
| How much compute did we use? | [Compute usage](images/production-compute.png) | Job and pipeline DBUs, throughput and AI attempts |

## Explore a repository

Find `[dev] GitHub Activity Insights` or `[prod] GitHub Activity Insights` under **Dashboards**.
The [seven-page sample](dashboard-preview.pdf) follows `demo/repo` through a missing file, a
ranking change and a metadata update using the public [test fixture](../src/macros/ci_fixture.sql).

1. Start on **Overview** and check the latest complete UTC date. The headline totals include
   all recorded dates. The leaderboard waits for a complete seven-day window.
2. Right-click a repository bar and choose **Drill to → Repo drill-down**. You can also use
   the repository picker. The report follows the same ID for 30 dates, even across a rename
   or transfer. It includes stars, forks, pull requests, bot share and metadata changes.
3. Check **Ranking history** for movement against the immediately preceding UTC date.
   The report leaves movement blank if that snapshot is missing. Reruns replace membership
   for the same reporting date.
4. Compare the **Activity heatmap** with **Today so far (UTC)**. The heatmap averages matching
   weekday hours across complete dates. Today's incomplete hours remain blank until processed.

## Enrichment and AI labels

**Enrichment budget** counts completed, quota-consuming GitHub fetches by the UTC receipt
directory. HTTP 304 responses appear separately. A transient retry without a landed receipt
does not contribute to this count.

The daily classifier uses public repository names, descriptions, topics and languages.
When both the description and topics are absent, the job checks for a [pinned README summary](data-model.md#classifying-repositories-with-sparse-metadata).
A repository with neither source stays unclassified. Cached predictions
remain valid while the input, taxonomy and classifier version match. A metadata change
invalidates the old label. A failed attempt can be retried on a later UTC date.

The initial deployment classifies at most one eligible repository when it creates the cache,
within the [daily limits](setup.md#defaults-and-limits). Dashboard queries read saved results.

On Free Edition, let the 03:00 UTC job work through the queue in rank order. At the default
25 attempts per day, 74 eligible repositories need at least three more daily runs. The
ranking can change between runs, and failed attempts count against the daily limit. Check
**Enrichment budget** for missing metadata and **Topic trends** for current coverage.

## Diagnose a refresh

```mermaid
flowchart TD
    A["Inspect the worker run"] --> B{"Did a task fail?"}
    B -->|Yes| C["Read the failed task and retry history"]
    B -->|No| D["Check latest complete hour and gaps"]
    C --> D
    D --> E{"Archive state"}
    E -->|Missing| F["Confirm source availability"]
    F --> G["Preview exact backfill range"]
    E -->|Landed| H["Compare receipt and bronze counts"]
    E -->|Loaded or empty| I["Review volume and baseline"]
    G --> J["Verify coverage after refresh"]
    H --> J
```

The intraday trigger and its worker can report different outcomes. Start with the worker.
A successful trigger alone cannot establish that ingestion succeeded. Verify coverage after the
next refresh, including the two seven-day windows if weekly growth is missing.

## Pipeline health

Open **Pipeline health** in GitHub Activity Insights to check the latest 30 days of worker runs.
A six-hour trigger hands work to the same daily job. The page counts the worker once and preserves
partial failures, even when the trigger succeeds. It combines hourly timeline slices and counts
each task with a failed attempt once per run. Skipped tasks are expected on intraday refreshes.

**Hours behind UTC** measures full hours since the newest loaded or confirmed empty archive ended.
Older gaps appear separately. Check the oldest missing hour against GH Archive before backfilling.
For landed files, compare receipts with bronze counts and check pipeline processing first.

The views use the configured warehouse ID to select the workspace and the deployment target to
select the worker. The publishing identity needs read access to `system.compute.warehouses` and
the Lakeflow jobs, run and task timeline tables. System records can arrive after a job finishes.

### Unusual activity

The health page recalculates spikes and drops when the dashboard refreshes. The latest seven-day
span ends at the newest completed archive. Each observation needs at least four complete matching
weekday and UTC hour samples from the prior eight weeks. Missing and landed hours stay out of
the baseline. A confirmed empty hour counts as zero.

A change from the median must reach all three thresholds to be flagged.

- 100 events
- 50% of the median
- Three scaled median absolute deviations (3 × 1.4826 × MAD)

These initial thresholds favour larger changes. Inspect the flagged hour and nearby archive
coverage before interpreting it as a behaviour change. A flag never initiates a backfill.

## Topic trends

The **Topic trends** page groups currently classified repositories in the weekly top 100.
Compare stars, forks, the leading repository and the change in stars by topic.
The previous week uses the same repositories and their current labels. This keeps a new
entrant from changing the comparison group between weeks. Growth stays blank when the prior
week is incomplete or its star count is zero.

The top counters show which repositories still need classification or metadata. Star share
is relative to the labelled subset. A new metadata fingerprint removes a stale label from
the comparison until a fresh prediction is available. Reading the page never runs inference.

### Evaluating the classifier

[The 26 reference cases](../src/models/intermediate/int_topic_reference.sql) cover all nine labels.
The examples were selected from public descriptions and tags before the 12 December daily
classification batch. The previously classified bootstrap repository was excluded.
Six disputed cases were confirmed by the project owner on 12 December. The remaining 20
references are provisional. The owner-reviewed group was selected for disagreement. The dashboard
reports each review group separately. This small targeted sample cannot establish accuracy across
all GitHub repositories.

The benchmark matches a saved prediction by repository ID and input hash. A changed description,
taxonomy or model version cannot substitute a new prediction for an older example. Agreement
is the number of matches divided by valid predictions. Invalid and unmatched predictions have
separate counts. No scored cases means no percentage.

Use the [blind review and disagreement guide](topic-review.md) to assess the original metadata
before seeing the model response. A changed input needs a new reference before scoring it.
The evaluation uses saved predictions and spends no additional inference budget.

## Compute usage on Free Edition

The **Compute usage** page reports 30 UTC dates of worker and Lakeflow pipeline usage in
Databricks units (DBUs), recorded AI classification attempts and DBUs per million bronze rows.
The denominator uses the date a file loaded, so backfills count on their processing date.
A day without loaded rows has no efficiency ratio.

**Free Edition costs $0.** The USD column shows a hypothetical paid-tier comparison using
effective list prices for the displayed usage. Prices match by cloud, SKU, unit and start time.
Corrections offset original usage. Missing usage or prices leave the estimate blank.
The comparison excludes shared SQL, model charges, discounts, credits and taxes.
These figures cannot tell you the remaining fair-use quota. Usage records can arrive late.

The publishing identity needs read access to `system.billing.usage`, `system.billing.list_prices`
and `system.lakeflow.pipelines` in addition to the health tables. The dashboard uses the
existing warehouse and refreshes. Pull request checks use synthetic meter and pricing data.

## Reading the numbers

The following examples come from the isolated [warehouse checks](../tests/verify_dashboard.py)
and [anomaly test](../src/models/ops/_anomalies.yml).

| Example | Expected result | Why |
|---|---|---|
| One task fails twice in a six-minute run | 360 seconds, one task with errors | The worker groups attempts by task name |
| A missing file appears after repair | One fewer gap | The audit reconciles receipts with bronze rows |
| A completed empty hour follows a 1,000-event median | Drop | A confirmed zero is valid data |
| Three historical samples for an hour | Insufficient history | At least four comparisons are required |
| Two valid predictions with one match, one invalid and one pending | 50% agreement on two cases | Invalid and pending predictions stay visible separately |
| A meter correction reverses four units, then reports one job unit and two pipeline units | Three DBUs | Corrections keep their sign |

## Free Edition operating notes

Keep dev schedules paused and run dev pipeline tests separately from production.
Use narrow backfills. Confirm the last successful worker run and check the pending hours
before requesting more history. Setting `topic_daily_limit` to zero pauses new
classification while leaving existing predictions available.

If compute becomes unavailable, check the workspace's usage notice before retrying.
The [Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
describe what happens when fair-use limits are reached.
