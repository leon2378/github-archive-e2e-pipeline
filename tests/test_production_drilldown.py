import json
from pathlib import Path
from unittest.mock import Mock

import pytest
from databricks.sdk.service.sql import StatementResponse

from verify_dashboard import verify_production


@pytest.fixture
def deployment():
    path = Path(__file__).resolve().parents[1] / "src/dashboards/gharchive_insights.lvdash.json"
    board = json.loads(path.read_text(encoding="utf-8"))
    released = {d["name"]: d.copy() for d in board["datasets"]}
    for dataset in board["datasets"]:
        dataset.update(catalog="workspace", schema="gharchive_gold")
    client = Mock()
    client.lakeview.get.return_value.serialized_dashboard = json.dumps(board)
    client.lakeview.get_published.return_value.warehouse_id = "published-warehouse"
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
    api.execute_statement.assert_called_once_with(
        statement="".join(released["ds_trending"]["queryLines"]),
        catalog="workspace",
        schema="gharchive_gold",
        warehouse_id="published-warehouse",
        row_limit=1,
        parameters=[],
        wait_timeout="30s",
    )


def test_missing_production_view_fails_the_check(deployment):
    client, resources, released = deployment
    client.statement_execution.execute_statement.return_value = StatementResponse.from_dict(
        {
            "statement_id": "failed-query",
            "status": {"state": "FAILED", "error": {"message": "[TABLE_OR_VIEW_NOT_FOUND]"}},
        }
    )
    with pytest.raises(RuntimeError, match=r"ds_trending.*gharchive_gold.*TABLE_OR_VIEW_NOT_FOUND"):
        verify_production(client, resources, released)


def test_wrong_gold_schema_is_rejected_before_querying(deployment):
    client, resources, released = deployment
    resources["schemas"]["gharchive"]["name"] = "another_schema"
    with pytest.raises(ValueError, match="workspace.another_schema_gold"):
        verify_production(client, resources, released)
    client.statement_execution.execute_statement.assert_not_called()
