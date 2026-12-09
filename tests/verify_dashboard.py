"""Check dashboard datasets against the dbt fixture or the deployed production warehouse."""

import json
import os
import re
import sys
import time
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
        for item in pages["repo_detail"]:
            query = item["widget"]["queries"][0]["query"]
            assert query["datasetName"] == source_query["datasetName"]
    finally:
        client.lakeview.trash(draft.dashboard_id)


def verify_production(client, resources, released_datasets):
    dashboard_id = resources["dashboards"]["gharchive_insights"]["id"]
    warehouse_id = client.lakeview.get_published(dashboard_id).warehouse_id
    if not warehouse_id:
        raise ValueError("The published dashboard has no SQL warehouse")

    board = json.loads(client.lakeview.get(dashboard_id).serialized_dashboard)
    datasets = {d["name"]: d for d in board["datasets"]}
    page = next(p for p in board["pages"] if p["name"] == "repo_detail")
    names = {
        q["query"]["datasetName"]
        for item in page["layout"]
        for q in item["widget"].get("queries", [])
    }
    if not names:
        raise ValueError("The deployed Repo drill-down page has no datasets")

    pipeline_schema = resources["schemas"]["gharchive"]
    catalog = pipeline_schema["catalog_name"]
    schema = pipeline_schema["name"] + "_gold"
    for name in sorted(names):
        saved = datasets[name]
        if (saved.get("catalog"), saved.get("schema")) != (catalog, schema):
            raise ValueError(f"Deployed dataset {name} must use {catalog}.{schema}")
        released_sql = "".join(released_datasets[name]["queryLines"]).strip()
        if "".join(saved["queryLines"]).strip() != released_sql:
            raise ValueError(f"Deployed SQL for {name} differs from the release")
        rows = run_dataset(
            client,
            saved,
            [],
            catalog=catalog,
            schema=schema,
            warehouse_id=warehouse_id,
            row_limit=1,
        )
        print(f"Repo drill-down: {name} succeeded in {catalog}.{schema} (sample rows: {len(rows)})")


def main(phase):
    board = Path("src/dashboards/gharchive_insights.lvdash.json").read_text(encoding="utf-8")
    datasets = {d["name"]: d for d in json.loads(board)["datasets"]}
    if phase == "production":
        verify_production(WorkspaceClient(), json.load(sys.stdin)["resources"], datasets)
        return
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
    if phase == "initial":
        verify_draft(client, board)
    date = StatementParameterListItem(name="report_date", type="DATE", value="2026-01-14")
    rows = query(datasets["ds_backfill"], [date])
    assert sum(int(row["hours"]) for row in rows) == 336, rows
    gaps = [(r["workflow_start"], r["workflow_end"]) for r in rows if r["workflow_start"]]
    expected = [("2026-01-02T00", "2026-01-02T01")] if phase == "initial" else []
    assert gaps == expected, rows
    assert all(int(r["hours"]) == 168 for r in rows if r["reporting_window"] == "Current")

    (budget,) = query(datasets["ds_budget"], [])
    assert (budget["requests_used"], budget["not_modified"]) == ("4", "1"), budget
    assert int(budget["requests_remaining"]) == int(budget["daily_limit"]) - 4, budget
    assert budget["trending_without_metadata"] == budget["waiting_in_queue"] == "0", budget
    assert not query(datasets["ds_metadata_backlog"], [])

    timeline = query(datasets["ds_trending"], [])
    by_day = {r["detail_date"]: r for r in timeline}
    assert len(timeline) == len(by_day) == 31, timeline
    assert {r["repo"] for r in timeline} == {"01. demo/repo"}, timeline
    assert {r["stars_in_window"] for r in timeline} == {"168"}, timeline
    assert by_day["2026-01-02"]["daily_stars"] == (None if phase == "initial" else "24"), by_day
    assert by_day["2026-01-07"]["attribute_changes"] is None, by_day
    assert by_day["2025-12-01"]["attribute_changes"].startswith("First seen: first/repo"), by_day
    note = by_day["2026-01-14"]["attribute_changes"]
    assert all(s in note for s in ("first/repo → demo/repo", "first → demo", "(none) → Python"))

    history = query(datasets["ds_rank_history"], [])
    dates = {r["as_of_date"]: r for r in history}
    assert all(r["repo_id"] == "1" for r in history), history
    assert len(history) == len(dates), history
    latest = dates["2026-01-14"]
    climbers = query(datasets["ds_climbers"], [])
    if phase == "initial":
        assert len(dates) == 1 and latest["entry_status"] == "No prior snapshot", history
        assert not climbers and latest["places_climbed"] is None, latest
    else:
        assert set(dates) == {"2026-01-11", "2026-01-14"}, history
        assert latest["entry_status"] == "New to top 20" and latest["days_in_top_20"] == "2", latest
        assert len(climbers) == 1 and climbers[0]["places_climbed"] == "20", climbers


if __name__ == "__main__":
    main(sys.argv[1])
