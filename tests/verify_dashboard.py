"""Execute the dashboard's saved SQL against the same isolated fixture as dbt."""

import json
import os
import re
import sys
import time
from pathlib import Path

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementParameterListItem, StatementState


def run_dataset(client, dataset, parameters):
    schema = os.environ["DBT_CI_SCHEMA"]
    if not re.fullmatch(r"gharchive_ci_[0-9]+_[0-9]+", schema):
        raise ValueError("Expected an isolated CI schema")
    result = client.statement_execution.execute_statement(
        catalog="workspace",
        schema=schema,
        warehouse_id=os.environ["DBT_WAREHOUSE_ID"],
        statement="".join(dataset["queryLines"]),
        parameters=parameters,
        wait_timeout="30s",
    )
    deadline = time.monotonic() + 180
    while result.status.state in (StatementState.PENDING, StatementState.RUNNING):
        if time.monotonic() > deadline:
            raise TimeoutError(dataset["name"])
        time.sleep(2)
        result = client.statement_execution.get_statement(result.statement_id)
    if result.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(f"{dataset['name']} failed: {result.status.error}")
    names = [column.name for column in result.manifest.schema.columns]
    return [dict(zip(names, row, strict=True)) for row in result.result.data_array or []]


def main(phase):
    board = Path("src/dashboards/gharchive_insights.lvdash.json")
    datasets = {d["name"]: d for d in json.loads(board.read_text())["datasets"]}
    client = WorkspaceClient(
        host=f"https://{os.environ['DBT_HOST']}", token=os.environ["DBT_ACCESS_TOKEN"]
    )
    date = StatementParameterListItem(name="report_date", type="DATE", value="2026-01-14")
    rows = run_dataset(client, datasets["ds_backfill"], [date])
    assert sum(int(row["hours"]) for row in rows) == 336, rows
    gaps = [(r["workflow_start"], r["workflow_end"]) for r in rows if r["workflow_start"]]
    expected = [("2026-01-02T00", "2026-01-02T01")] if phase == "initial" else []
    assert gaps == expected, rows
    assert all(int(r["hours"]) == 168 for r in rows if r["reporting_window"] == "Current")

    (budget,) = run_dataset(client, datasets["ds_budget"], [])
    assert (budget["requests_used"], budget["not_modified"]) == ("4", "1"), budget
    assert int(budget["requests_remaining"]) == int(budget["daily_limit"]) - 4, budget
    assert budget["trending_without_metadata"] == budget["waiting_in_queue"] == "0", budget
    assert not run_dataset(client, datasets["ds_metadata_backlog"], [])

    history = run_dataset(client, datasets["ds_rank_history"], [])
    dates = {r["as_of_date"]: r for r in history}
    assert all(r["repo_id"] == "1" for r in history), history
    assert len(history) == len(dates), history
    latest = dates["2026-01-14"]
    climbers = run_dataset(client, datasets["ds_climbers"], [])
    if phase == "initial":
        assert len(dates) == 1 and latest["entry_status"] == "No prior snapshot", history
        assert not climbers and latest["places_climbed"] is None, latest
    else:
        assert set(dates) == {"2026-01-11", "2026-01-14"}, history
        assert latest["entry_status"] == "New to top 20" and latest["days_in_top_20"] == "2", latest
        assert len(climbers) == 1 and climbers[0]["places_climbed"] == "20", climbers


if __name__ == "__main__":
    main(sys.argv[1])
