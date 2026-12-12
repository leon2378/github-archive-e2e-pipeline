# Design decisions

[Project overview](../README.md) · [Operational guide](operations.md)

The key choices, and the trade-offs behind them.

- **Slim at ingestion.** Ingestion keeps each event's envelope plus its scalar payload fields,
  and drops nested objects (avatar/URL blocks, PR and issue bodies). That roughly halves the data
  to land and store (−55% measured), and gives one uniform bronze shape across ~18 event types.
  Trade-off: dropped fields can't be recovered from bronze, so the ingestion script is the one
  place to change if a new metric needs them.
- **One orchestrator for the whole run.** Extraction first ran on GitHub Actions, on the assumption
  that Free Edition compute couldn't reach outside websites. Then GitHub's scheduler never fired
  for this repo: zero scheduled runs across three attempts on two nights, with no incident
  reported. Testing egress from serverless compute showed GH Archive and the GitHub API are both
  reachable, so ingestion moved into the Lakeflow Job as its first tasks. One scheduler, which
  has fired on time every night, now runs everything in order, and GitHub Actions is left to
  CI/CD and manual backfills. Files still land in a volume before processing, which keeps
  extraction replayable and separate from transformation.
- **Idempotent, self-healing ingestion.** Files are named by hour and skipped if already present,
  so the daily run uses an overlapping 48-hour window. A missed run fixes itself the next day,
  and backfills can be re-run safely. Production also retries up to 24 older missing hours from
  the previous dbt build, least recently attempted first. Ingestion records its requested hours
  before downloading and writes a separate outcome receipt after landing. Filtered exports use a
  separate prefix. The dbt model `ops_archive_hours` reconciles receipts with bronze file paths.
  It bridges missed production schedules from the first audited production run and only expects
  explicitly requested hours for manual backfills. Pre-existing bronze files count as loaded.
  The file-level counts update incrementally. A backfill exits with an error if a requested hour
  is still unpublished after 36 hours. Enrichment reads the UTC day's landed records and skips
  finished repo IDs. It checkpoints every 50 queue items and counts completed quota-consuming
  fetches toward the daily budget across retries. The job retries once after a transient failure.
  A process interruption can replay the in-flight batch. The `--force` option rechecks the queue.
  Raw repeats stay visible in the staging uniqueness warning. The incremental
  `int_events_by_id` table keeps the first observation of each event ID. Both activity facts
  aggregate these canonical rows. A replay days later can advance the watermark without counting
  another star, push or event. On upgrade the first dbt build recomputes the existing activity
  facts, including historical dates, and removes obsolete pre-upgrade groups.
- **Explicit bronze schema with rescued data.** New or unexpected fields go to `_rescued_data`
  instead of breaking the stream. `payload` has a different shape for each event type, so it's
  kept as JSON text and parsed in silver.
- **A Lakeflow pipeline for bronze and silver, dbt for business logic.** Bronze and silver run in
  a Lakeflow pipeline, which has Auto Loader, streaming and expectations built in. Gold lives in
  dbt, where business logic is plain SQL that is version-controlled, tested, and portable to
  other warehouses.
- **Enrichment driven by a dbt queue.** The daily job builds the activity models, rankings and
  queue before calling the API. Trending repositories without metadata get the first requests.
  Other trending repositories, identity repairs, active repositories and stale refreshes follow.
  Production allows up to 1,500 quota-consuming fetches per UTC day, using landed receipts to
  share the budget across retries.
- **Conditional requests to stay within quota.** A read-only GitHub token, kept in a Databricks
  secret scope, allows 5,000 requests an hour. The queue carries each repo's last ETag, and a
  repo that hasn't changed answers 304, which doesn't count against the limit, so re-checking it
  is free. Busy repos change daily and still cost a request; the savings come from the weekly
  refresh of quieter repos. The job stops cleanly when quota runs low, and missing or blocked
  repos are recorded and skipped for 30 days instead of being retried every run.
- **Slowly changing attributes vs fast-moving metrics.** Name, owner, language, topics, license
  and status are tracked as a Type 2 slowly changing dimension with `AUTO CDC`, so renames and
  transfers keep their history. Stars and forks change daily, so they go into a periodic snapshot
  fact instead; otherwise every active repo would get a new version every day.
- **Fetch log separate from history.** Every API attempt (200, 304, 404, …) lands in
  `silver_repo_fetches`, but only successful fetches feed the history. A 304 or 404 carries no
  attributes and would otherwise blank out a repo's history. The fetch log supplies ETags,
  availability and last-checked times instead.
- **Stable keys.** Facts join to `dim_repo` on `repo_id`, which survives renames and ownership
  transfers. Names are for display only.
- **Same-day enrichment.** A second incremental Lakeflow pass loads the fetches that landed.
  dbt then updates the repository dimension, snapshots, and reports that use metadata. The
  final task refreshes the published dashboard after the data checks pass. Repositories still
  waiting on API quota or a successful fetch appear in the enrichment backlog.
- **Quality gates at two layers.** Pipeline expectations drop invalid rows and flag unknown event
  types and HTTP statuses, with results in the pipeline UI. dbt tests enforce grain and value
  ranges; unit tests check the trending, language, snapshot, dimension and queue logic against
  hand-computed results; and a singular test checks that every repo's history is an unbroken
  chain with exactly one current version.
- **Incremental models that handle late data.** Gold facts recompute only the dates that received
  new rows (tracked with `_loaded_through`) and merge them. Backfilling last month fixes last
  month's aggregates without a full refresh.
- **Dev/prod isolation with safe deploys.** Each target gets its own schemas, pipeline, job and
  dashboard. Dev schedules are paused, and dev runs stay small (a 3-hour look-back and 50 API
  calls) to save Free Edition's daily quota. CI deploys prod from `main`, and it refuses
  destructive changes (anything that deletes or recreates a resource) until someone reviews the
  plan and approves it by hand.
- **Dashboard as code.** The AI/BI dashboard is a JSON file in the repo. Its queries use
  unqualified table names, and each target points them at its own gold schema, so the dev and
  prod dashboards come from one definition.
- **Freshness monitoring.** `dbt source freshness` warns when the newest event is 36 hours old
  and fails the job after 72 hours. A final dbt test flags any requested hour still missing or
  awaiting a complete load after 36 hours.
