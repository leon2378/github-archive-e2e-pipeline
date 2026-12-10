import json
from copy import deepcopy
from pathlib import Path
from unittest.mock import Mock, call

import pytest
from databricks.sdk.service.sql import StatementParameterListItem, StatementResponse
from verify_dashboard import repository_parameter, verify_production


@pytest.fixture
def deployment():
    path = Path(__file__).resolve().parents[1] / "src/dashboards/gharchive_insights.lvdash.json"
    released = json.loads(path.read_text(encoding="utf-8"))
    board = deepcopy(released)
    for dataset in board["datasets"]:
        dataset.update(catalog="workspace", schema="gharchive_gold")
    client = Mock()
    client.lakeview.get.return_value.serialized_dashboard = json.dumps(board)
    client.lakeview.get.return_value.update_time = "2026-12-08T11:00:00+11:00"
    client.lakeview.get_published.return_value.warehouse_id = "published-warehouse"
    client.lakeview.get_published.return_value.revision_create_time = "2026-12-08T00:00:01Z"
    client.statement_execution.execute_statement.return_value = StatementResponse.from_dict(
        {
            "status": {"state": "SUCCEEDED"},
            "manifest": {"schema": {"columns": [{"name": "repo"}]}},
            "result": {},
        }
    )
    resources = {
        "dashboards": {"gharchive_insights": {"id": "deployed-dashboard"}},
        "schemas": {"gharchive": {"catalog_name": "workspace", "name": "gharchive"}},
    }
    return client, resources, released


def test_every_released_dataset_runs_once_even_when_no_rows_match(deployment, capsys):
    client, resources, released = deployment
    api = client.statement_execution
    verify_production(client, resources, released)
    expected = dict(
        catalog="workspace",
        schema="gharchive_gold",
        warehouse_id="published-warehouse",
        row_limit=1,
        wait_timeout="30s",
    )
    params = {
        "ds_trending": repository_parameter(),
        "ds_backfill": [StatementParameterListItem(name="report_date", type="DATE")],
    }
    statements = [
        call(statement="".join(d["queryLines"]), parameters=params.get(d["name"], []), **expected)
        for d in released["datasets"]
    ]
    api.execute_statement.assert_has_calls(statements, any_order=True)
    assert api.execute_statement.call_count == len(statements)
    assert (
        f"{len(statements)} datasets across {len(released['pages'])} published"
        in capsys.readouterr().out
    )


def test_missing_production_view_on_another_page_fails_the_check(deployment):
    client, resources, released = deployment
    api = client.statement_execution.execute_statement
    hourly = next(d for d in released["datasets"] if d["name"] == "ds_today")

    def execute(*, statement, **kwargs):
        if statement != "".join(hourly["queryLines"]):
            return api.return_value
        return StatementResponse.from_dict(
            {
                "statement_id": "failed-query",
                "status": {"state": "FAILED", "error": {"message": "[TABLE_OR_VIEW_NOT_FOUND]"}},
            }
        )

    api.side_effect = execute
    with pytest.raises(RuntimeError, match=r"ds_today.*gharchive_gold.*TABLE_OR_VIEW_NOT_FOUND"):
        verify_production(client, resources, released)


@pytest.mark.parametrize("missing", ["pages", "datasets"])
def test_missing_deployed_page_or_dataset_is_reported(deployment, missing):
    client, resources, released = deployment
    draft = client.lakeview.get.return_value
    board = json.loads(draft.serialized_dashboard)
    removed = board[missing].pop(0)
    draft.serialized_dashboard = json.dumps(board)
    with pytest.raises(ValueError, match=removed["name"]):
        verify_production(client, resources, released)
    client.statement_execution.execute_statement.assert_not_called()


def test_changed_page_dataset_reference_is_reported(deployment):
    client, resources, released = deployment
    draft = client.lakeview.get.return_value
    board = json.loads(draft.serialized_dashboard)
    backfill = next(p for p in board["pages"] if p["name"] == "backfill")
    widget = next(item["widget"] for item in backfill["layout"] if item["widget"].get("queries"))
    widget["queries"][0]["query"]["datasetName"] = "ds_today"
    draft.serialized_dashboard = json.dumps(board)
    with pytest.raises(ValueError, match="page backfill"):
        verify_production(client, resources, released)
    client.statement_execution.execute_statement.assert_not_called()


def test_changed_published_date_parameter_is_reported(deployment):
    client, resources, released = deployment
    draft = client.lakeview.get.return_value
    board = json.loads(draft.serialized_dashboard)
    backfill = next(d for d in board["datasets"] if d["name"] == "ds_backfill")
    backfill["parameters"][0]["dataType"] = "STRING"
    draft.serialized_dashboard = json.dumps(board)
    with pytest.raises(ValueError, match="parameters for ds_backfill"):
        verify_production(client, resources, released)


def test_wrong_gold_schema_is_rejected_before_querying(deployment):
    client, resources, released = deployment
    resources["schemas"]["gharchive"]["name"] = "another_schema"
    with pytest.raises(ValueError, match="workspace.another_schema_gold"):
        verify_production(client, resources, released)
    client.statement_execution.execute_statement.assert_not_called()


@pytest.mark.parametrize("revision", [None, "2026-12-07T23:59:59.999Z"])
def test_unverified_or_older_publication_fails_before_running_draft_sql(deployment, revision):
    client, resources, released = deployment
    client.lakeview.get_published.return_value.revision_create_time = revision
    with pytest.raises(ValueError, match="published"):
        verify_production(client, resources, released)
    client.statement_execution.execute_statement.assert_not_called()
