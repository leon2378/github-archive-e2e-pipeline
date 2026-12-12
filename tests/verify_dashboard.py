"""Check dashboard datasets against the dbt fixture or the deployed production warehouse."""

import json
import os
import re
import sys
import time
from datetime import datetime
from functools import partial
from pathlib import Path

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.dashboards import Dashboard
from databricks.sdk.service.sql import StatementParameterListItem, StatementState


def ci_schema():
    schema = os.environ["DBT_CI_SCHEMA"]
    if not re.fullmatch(r"gharchive_ci_[0-9]+_[0-9]+", schema):
        raise ValueError("Expected an isolated CI schema")
    return schema


def run_dataset(client, dataset, parameters, *, catalog, schema, warehouse_id, row_limit=None):
    result = client.statement_execution.execute_statement(
        catalog=catalog,
        schema=schema,
        warehouse_id=warehouse_id,
        statement="".join(dataset["queryLines"]),
        parameters=parameters,
        row_limit=row_limit,
        wait_timeout="30s",
    )
    deadline = time.monotonic() + 180
    while result.status.state in (StatementState.PENDING, StatementState.RUNNING):
        if time.monotonic() > deadline:
            client.statement_execution.cancel_execution(result.statement_id)
            raise TimeoutError(f"{dataset['name']} timed out in {catalog}.{schema}")
        time.sleep(2)
        result = client.statement_execution.get_statement(result.statement_id)
    if result.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(
            f"{dataset['name']} failed in {catalog}.{schema} "
            f"(statement {result.statement_id}): {result.status.error}"
        )
    names = [column.name for column in result.manifest.schema.columns]
    data = result.result.data_array if result.result else None
    return [dict(zip(names, row, strict=True)) for row in data or []]


def verify_draft(client, board):
    schema = ci_schema()
    draft = client.lakeview.create(
        Dashboard(
            display_name=f"Dashboard check {schema}",
            serialized_dashboard=board,
            warehouse_id=os.environ["DBT_WAREHOUSE_ID"],
        ),
        dataset_catalog="workspace",
        dataset_schema=schema,
    )
    try:
        loaded = json.loads(client.lakeview.get(draft.dashboard_id).serialized_dashboard)
        pages = {p["name"]: p["layout"] for p in loaded["pages"]}
        assert set(pages) == {p["name"] for p in json.loads(board)["pages"]}
        source = next(w["widget"] for w in pages["overview"] if w["widget"]["name"] == "w_trending")
        source_query = source["queries"][0]["query"]
        assert any(f["expression"] == "MAX(`stars_in_window`)" for f in source_query["fields"])
        widgets = {i["widget"]["name"]: i["widget"] for i in pages["repo_detail"]}
        picker = widgets["w_repo_pick"]
        choices, selection = (q["query"] for q in picker["queries"])
        assert choices["datasetName"] == source_query["datasetName"] == "ds_repo_choices"
        assert choices["fields"][0]["expression"] == source_query["fields"][0]["expression"]
        assert selection["parameters"][0]["keyword"] == "repository"
        for name in ("w_repo_summary", "w_repo_timeline"):
            assert widgets[name]["queries"][0]["query"]["datasetName"] == selection["datasetName"]
        widgets = {item["widget"]["name"]: item["widget"] for item in pages["activity_heatmap"]}
        picker = widgets["w_heatmap_dates"]
        chart = widgets["w_activity_heatmap"]
        (bound,) = picker["spec"]["encodings"]["fields"]
        (date_query,) = picker["queries"]
        (chart_query,) = chart["queries"]
        assert picker["spec"]["widgetType"] == "filter-date-range-picker"
        assert (bound["queryName"], bound["fieldName"]) == (date_query["name"], "activity_date")
        assert date_query["query"]["fields"][0]["expression"] == "`activity_date`"
        assert date_query["query"]["datasetName"] == chart_query["query"]["datasetName"]
        assert chart["spec"]["widgetType"] == "heatmap"
        metric = chart["spec"]["encodings"]["color"]["fieldName"]
        assert {"name": metric, "expression": "AVG(`events`)"} in chart_query["query"]["fields"]
    finally:
        client.lakeview.trash(draft.dashboard_id)


def repository_parameter(value=None):
    return [StatementParameterListItem(name="repository", type="STRING", value=value)]


def page_datasets(board):
    return {
        page["name"]: {
            query["query"]["datasetName"]
            for item in page["layout"]
            for query in item["widget"].get("queries", [])
        }
        for page in board["pages"]
    }


def statement_parameters(dataset):
    # Typed NULL selects the report's default repository or latest complete reporting date.
    return [
        StatementParameterListItem(name=parameter["keyword"], type=parameter["dataType"])
        for parameter in sorted(dataset.get("parameters", []), key=lambda p: p["keyword"])
    ]


def verify_production(client, resources, release):
    dashboard_id = resources["dashboards"]["gharchive_insights"]["id"]
    published = client.lakeview.get_published(dashboard_id)
    warehouse_id = published.warehouse_id
    if not warehouse_id:
        raise ValueError("The published dashboard has no SQL warehouse")

    # Lakeview exposes definition JSON on the draft and only revision metadata on the publication.
    draft = client.lakeview.get(dashboard_id)
    if not published.revision_create_time or not draft.update_time:
        raise ValueError("Cannot verify the published dashboard revision without both timestamps")
    if datetime.fromisoformat(draft.update_time) > datetime.fromisoformat(
        published.revision_create_time
    ):
        raise ValueError("The dashboard draft is newer than its published revision")
    board = json.loads(draft.serialized_dashboard)
    datasets = {d["name"]: d for d in board["datasets"]}
    released_datasets = {d["name"]: d for d in release["datasets"]}
    if not datasets or datasets.keys() != released_datasets.keys():
        difference = sorted(datasets.keys() ^ released_datasets.keys())
        raise ValueError(
            f"Deployed dashboard dataset inventory differs from the release: {difference}"
        )
    pages = page_datasets(board)
    released_pages = page_datasets(release)
    if not pages or pages.keys() != released_pages.keys():
        raise ValueError(
            f"Deployed dashboard pages differ: {sorted(pages.keys() ^ released_pages.keys())}"
        )
    for page, names in pages.items():
        if names != released_pages[page] or not names <= datasets.keys():
            raise ValueError(
                f"Dataset references on dashboard page {page} do not match the release"
            )

    pipeline_schema = resources["schemas"]["gharchive"]
    catalog = pipeline_schema["catalog_name"]
    schema = pipeline_schema["name"] + "_gold"
    for name, saved in sorted(datasets.items()):
        if (saved.get("catalog"), saved.get("schema")) != (catalog, schema):
            raise ValueError(f"Deployed dataset {name} must use {catalog}.{schema}")
        expected = released_datasets[name]
        released_sql = "".join(expected["queryLines"]).strip()
        if "".join(saved["queryLines"]).strip() != released_sql:
            raise ValueError(f"Deployed SQL for {name} differs from the release")
        parameters = statement_parameters(saved)
        if parameters != statement_parameters(expected):
            raise ValueError(f"Deployed parameters for {name} differ from the release")
        rows = run_dataset(
            client,
            saved,
            parameters,
            catalog=catalog,
            schema=schema,
            warehouse_id=warehouse_id,
            row_limit=1,
        )
        print(f"{name} succeeded in {catalog}.{schema} (sample rows: {len(rows)})")
    print(f"Verified {len(datasets)} datasets across {len(pages)} published dashboard pages.")


def verify_repository_identity(query, datasets):
    def with_fixture(name, tables, parameters):
        dataset = datasets[name]
        sql = [f"with {tables}\nselect * from (", *dataset["queryLines"], ")"]
        return query({**dataset, "queryLines": sql}, parameters)

    # Two IDs share a name, and the first ID also changes its name.
    facts = """fct_repo_daily_activity(repo_id, repo_name, event_date, pull_requests_merged,
        pull_requests_opened, bot_events, total_events, unique_human_actors) as (
        values (1, 'org/old', date '2026-01-01', 70, 1, 0, 70, 1),
               (1, 'org/new', date '2026-01-02', 60, 1, 0, 60, 1),
               (2, 'org/old', date '2026-01-02', 10, 1, 0, 10, 1))"""
    leaderboard = with_fixture("ds_automation", facts, [])
    assert {(r["repo_id"], r["repo_name"], r["prs_merged"]) for r in leaderboard} == {
        ("1", "org/new", "130"),
        ("2", "org/old", "10"),
    }, leaderboard
    for fixture_id, expected in ((1, "No language"), (2, "Not enriched yet")):
        metadata = (
            f"dim_repo as (select {fixture_id}L as repo_id, cast(null as string) as language)"
        )
        for name, parameters in (
            ("ds_repo_choices", []),
            ("ds_trending", repository_parameter("1")),
        ):
            rows = with_fixture(name, metadata, parameters)
            assert {row["language"] for row in rows} == {expected}, (name, rows)


def verify_heatmap(query, dataset):
    # Two complete Mondays in range, one partial Monday, and a complete day outside each bound.
    sql = """with ops_archive_days(source_date, complete_hours) as (
        values (date '2026-05-25', 24), (date '2026-06-01', 24), (date '2026-06-08', 24),
               (date '2026-06-15', 23), (date '2026-06-16', 24)
    ), fct_hourly_activity(event_date, event_hour, events) as (
        values (date '2026-05-25', 0, 1000), (date '2026-06-01', 0, 3),
               (date '2026-06-01', 0, 5), (date '2026-06-08', 23, 6),
               (date '2026-06-15', 0, 500), (date '2026-06-16', 0, 1000)
    ) select weekday_utc, hour_utc, count(*) as samples, avg(events) as mean_events
    from ("""
    filtered = """
) where activity_date between date '2026-06-01' and date '2026-06-15'
    group by weekday_utc, hour_utc"""
    rows = query({**dataset, "queryLines": [sql, *dataset["queryLines"], filtered]}, [])
    assert len(rows) == 24 and {r["weekday_utc"] for r in rows} == {"1 Mon"}, rows
    assert all(int(r["samples"]) == 2 for r in rows), rows
    means = {r["hour_utc"]: float(r["mean_events"]) for r in rows}
    expected = {f"{hour:02}:00": 0.0 for hour in range(24)}
    expected.update({"00:00": 4.0, "23:00": 3.0})
    assert means == expected, rows


def verify_topics(query, dataset, phase):
    (report,) = query(dataset, [])
    (counts,) = query(
        {
            "name": "topic_cache",
            "queryLines": ["select count(*) as attempts from fct_repo_topic_attempts"],
        },
        [],
    )
    assert report["repo_id"] == "1", report
    if phase == "initial":
        assert counts["attempts"] == "0" and report["classification_status"] == "Awaiting metadata"
    elif phase == "repaired":
        assert counts["attempts"] == "1" and report["classification_status"] == "Classified", report
        assert report["ai_topic"], report
    else:
        # Changed metadata invalidates the old label. Today's recorded attempt consumed the budget.
        assert counts["attempts"] == "1" and report["classification_status"] == "Queued", report
        assert report["ai_topic"] is None, report


def verify_health(query, datasets, initial):
    (counts,) = query(datasets["ds_anomaly_counts"], [])
    assert counts["spikes"] == counts["drops"] == counts["evaluated"] == "0", counts
    assert counts["warming_up"] == "168" and not query(datasets["ds_anomaly_hours"], [])
    (health,) = query(datasets["ds_archive_health"], [])
    assert int(health["missing_hours"]) == int(initial), health
    assert health["waiting_hours"] == "0" and int(health["lag_hours"]) >= 0
    assert health["latest_hour"].startswith("2026-01-15 02:00"), health
    gaps = query(datasets["ds_archive_gaps"], [])
    assert len(gaps) == int(initial), gaps
    if gaps:
        assert gaps[0]["slot_utc"].startswith("2026-01-02 00:00"), gaps
    partial, complete = query(datasets["ds_worker_runs"], [])
    assert complete["refresh_type"] == "Daily" and complete["outcome"] == "Succeeded", complete
    assert complete["elapsed_seconds"] == "3660" and complete["failed_task_count"] == "0"
    assert partial["refresh_type"] == "Intraday" and partial["outcome"] == "Partial failure"
    assert partial["failed_task_count"] == "1" and partial["failed_tasks"] == "ingest_gharchive"


def verify_topic_trends(query, datasets, phase):
    (coverage,) = query(datasets["ds_topic_coverage"], [])
    assert coverage["ranked"] == "1"
    assert int(coverage["classified"]) == int(phase == "repaired"), coverage
    assert int(coverage["pending"]) == int(phase == "topic_changed"), coverage
    assert int(coverage["needs_metadata"]) == int(phase == "initial"), coverage
    rows = query(datasets["ds_topic_trends"], [])
    if phase == "repaired":
        (trend,) = rows
        assert trend["stars"] == trend["prior_stars"] == "168", trend
        assert float(trend["share_pct"]) == 100 and float(trend["growth_pct"]) == 0
        assert trend["leading_repo"] == "demo/repo"
    else:
        assert not rows, rows


def verify_topic_evaluation(query, datasets):
    # The CI repository has no match in the real reference set.
    groups = query(datasets["ds_topic_quality"], [])
    assert groups and all(r["agreement_pct"] is None and r["scored"] == "0" for r in groups)
    assert all(r["waiting"] == r["reference_count"] for r in groups)
    assert not query(datasets["ds_topic_misses"], [])
    reference = """with rpt_topic_evaluation(review_group, verdict) as (
        values ('Owner reviewed','Match'), ('Owner reviewed','Mismatch'),
               ('Owner reviewed','No valid label'), ('Owner reviewed','Not scored'),
               ('Provisional','Match')
    ) """
    ds = datasets["ds_topic_quality"]
    rows = query({**ds, "queryLines": [reference, *ds["queryLines"]]}, [])
    scores = {r["review_group"]: float(r["agreement_pct"]) for r in rows}
    assert scores == {"Owner reviewed": 50.0, "Provisional": 100.0}, rows


def verify_compute(query, datasets):
    rows = query(datasets["ds_compute_daily"], [])
    assert len(rows) == 30
    unpriced, priced, empty = rows[:3]
    assert unpriced["price_status"] == "Missing price" and unpriced["list_usd"] is None
    assert float(unpriced["dbu"]) == 1.5
    assert priced["usage_date"] == "2026-01-14" and float(priced["list_usd"]) == 1.6
    assert float(priced["worker_dbu"]) == 1 and float(priced["pipeline_dbu"]) == 2
    assert float(priced["dbu"]) == 3 and int(priced["bronze_rows"]) == 24
    assert float(priced["dbu_per_million"]) == 125000
    assert empty["price_status"] == "No usage records" and empty["dbu"] is None


def main(phase):
    board = Path("src/dashboards/gharchive_insights.lvdash.json").read_text(encoding="utf-8")
    release = json.loads(board)
    if phase == "production":
        verify_production(WorkspaceClient(), json.load(sys.stdin)["resources"], release)
        return
    datasets = {d["name"]: d for d in release["datasets"]}
    client = WorkspaceClient(
        host=f"https://{os.environ['DBT_HOST']}", token=os.environ["DBT_ACCESS_TOKEN"]
    )
    query = partial(
        run_dataset,
        client,
        catalog="workspace",
        schema=ci_schema(),
        warehouse_id=os.environ["DBT_WAREHOUSE_ID"],
    )
    verify_topics(query, datasets["ds_repo_topics"], phase)
    verify_topic_trends(query, datasets, phase)
    if phase == "topic_changed":
        return
    initial = phase == "initial"
    verify_health(query, datasets, initial)
    (kpis,) = query(datasets["ds_kpis"], [])
    assert int(kpis["total_events"]) == (338 if initial else 339), kpis
    assert int(kpis["stars"]) == (335 if initial else 336), kpis
    assert (kpis["active_repos"], kpis["prs_merged"], kpis["releases"]) == ("1", "2", "0")
    assert float(kpis["bot_share_pct"]) == 0, kpis
    daily_prs = query(datasets["ds_prs"], [])
    assert daily_prs and all(int(row["pull_requests"]) == 0 for row in daily_prs), daily_prs
    assert "2026-01-15" not in {row["event_date"] for row in daily_prs}
    if initial:
        verify_draft(client, board)
        verify_repository_identity(query, datasets)
        verify_heatmap(query, datasets["ds_activity_heatmap"])
        verify_topic_evaluation(query, datasets)
        verify_compute(query, datasets)
    date = StatementParameterListItem(name="report_date", type="DATE", value="2026-01-14")
    rows = query(datasets["ds_backfill"], [date])
    assert sum(int(row["hours"]) for row in rows) == 336, rows
    gaps = [(r["workflow_start"], r["workflow_end"]) for r in rows if r["workflow_start"]]
    expected = [("2026-01-02T00", "2026-01-02T01")] if initial else []
    assert gaps == expected, rows
    assert all(int(r["hours"]) == 168 for r in rows if r["reporting_window"] == "Current")

    (budget,) = query(datasets["ds_budget"], [])
    requests_used = 4 if initial else 5
    assert int(budget["requests_used"]) == requests_used and budget["not_modified"] == "1", budget
    assert int(budget["requests_remaining"]) == int(budget["daily_limit"]) - requests_used, budget
    expected_backlog = "1" if initial else "0"
    assert budget["trending_without_metadata"] == budget["waiting_in_queue"] == expected_backlog
    backlog = query(datasets["ds_metadata_backlog"], [])
    if initial:
        (waiting,) = backlog
        assert waiting["repo_name"] == "demo/repo" and waiting["as_of_date"] == "2026-01-14"
        assert waiting["queue_position"] == "1" and waiting["status"] == "Queued", waiting
    else:
        assert not backlog, backlog

    languages = query(datasets["ds_languages"], [])
    if initial:
        assert not languages, languages
    else:
        (language,) = languages
        assert language["language"] == "Python" and language["stars_in_window"] == "168", language

    (choice,) = query(datasets["ds_repo_choices"], [])
    assert choice["repo"] == "demo/repo #1", choice
    timeline = query(datasets["ds_trending"], repository_parameter())
    by_day = {r["detail_date"]: r for r in timeline}
    assert len(timeline) == len(by_day) == (30 if initial else 31), timeline
    assert {r["repo"] for r in timeline} == {"01. demo/repo"}, timeline
    assert {r["language"] for r in timeline} == ({"Not enriched yet"} if initial else {"Python"})
    for label in (choice["repo"], "name/before-transfer #1", "01. demo/repo"):
        filtered = query(datasets["ds_trending"], repository_parameter(label))
        assert {r["detail_date"] for r in filtered} == set(by_day), label
    assert not query(datasets["ds_trending"], repository_parameter("missing/repo #999"))
    assert {r["stars_in_window"] for r in timeline} == {"168"}, timeline
    assert by_day["2026-01-02"]["daily_stars"] == (None if initial else "24"), by_day
    assert by_day["2026-01-07"]["attribute_changes"] is None, by_day
    if initial:
        assert all(row["attribute_changes"] is None for row in timeline), timeline
    else:
        assert by_day["2025-12-01"]["attribute_changes"].startswith("First seen: first/repo")
        note = by_day["2026-01-14"]["attribute_changes"]
        assert all(s in note for s in ("first/repo → demo/repo", "first → demo", "(none) → Python"))

    history = query(datasets["ds_rank_history"], [])
    dates = {r["as_of_date"]: r for r in history}
    assert all(r["repo_id"] == "1" for r in history), history
    assert len(history) == len(dates), history
    latest = dates["2026-01-14"]
    climbers = query(datasets["ds_climbers"], [])
    if initial:
        assert len(dates) == 1 and latest["entry_status"] == "No prior snapshot", history
        assert not climbers and latest["places_climbed"] is None, latest
    else:
        old = query(datasets["ds_trending"], repository_parameter("02. old/repo"))
        assert {r["repo_id"] for r in old} == {"1"} and len(old) == len(timeline), old
        assert set(dates) == {"2026-01-11", "2026-01-14"}, history
        assert latest["entry_status"] == "New to top 20" and latest["days_in_top_20"] == "2", latest
        assert len(climbers) == 1 and climbers[0]["places_climbed"] == "20", climbers


if __name__ == "__main__":
    main(sys.argv[1])
