import json
from pathlib import Path
from unittest.mock import Mock, call

import pytest
from databricks.sdk.service.sql import StatementResponse
from verify_dashboard import repository_parameter, verify_production


@pytest.fixture
def deployment():
    path = Path(__file__).resolve().parents[1] / "src/dashboards/gharchive_insights.lvdash.json"
    board = json.loads(path.read_text(encoding="utf-8"))
    released = {d["name"]: d.copy() for d in board["datasets"]}
    for dataset in board["datasets"]:
        dataset.update(catalog="workspace", schema="gharchive_gold")
    client = Mock()
    client.lakeview.get.return_value.serialized_dashboard = json.dumps(board)
    client.lakeview.get.return_value.update_time = "2026-12-08T11:00:00+11:00"
    client.lakeview.get_published.return_value.warehouse_id = "published-warehouse"
    client.lakeview.get_published.return_value.revision_create_time = "2026-12-08T00:00:01Z"
    resources = {
        "dashboards": {"gharchive_insights": {"id": "deployed-dashboard"}},
        "schemas": {"gharchive": {"catalog_name": "workspace", "name": "gharchive"}},
    }
    return client, resources, released


def test_empty_production_ranking_still_checks_saved_sql(deployment):
    client, resources, released = deployment
    api = client.statement_execution
    api.execute_statement.return_value = StatementResponse.from_dict(
        {
            "status": {"state": "SUCCEEDED"},
            "manifest": {"schema": {"columns": [{"name": "repo"}]}},
            "result": {},
        }
    )
    verify_production(client, resources, released)
    expected = dict(
        catalog="workspace",
        schema="gharchive_gold",
        warehouse_id="published-warehouse",
        row_limit=1,
        wait_timeout="30s",
    )
    assert api.execute_statement.call_args_list == [
        call(statement="".join(released[name]["queryLines"]), parameters=params, **expected)
        for name, params in (("ds_repo_choices", []), ("ds_trending", repository_parameter()))
    ]


def test_missing_production_view_fails_the_check(deployment):
    client, resources, released = deployment
    client.statement_execution.execute_statement.side_effect = [
        StatementResponse.from_dict(
            {
                "status": {"state": "SUCCEEDED"},
                "manifest": {"schema": {"columns": []}},
                "result": {},
            }
        ),
        StatementResponse.from_dict(
            {
                "statement_id": "failed-query",
                "status": {"state": "FAILED", "error": {"message": "[TABLE_OR_VIEW_NOT_FOUND]"}},
            }
        ),
    ]
    with pytest.raises(RuntimeError, match=r"ds_trending.*gharchive_gold.*TABLE_OR_VIEW_NOT_FOUND"):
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
