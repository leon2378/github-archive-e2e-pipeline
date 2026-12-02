"""Read a bounded result from a bundle-managed Databricks SQL table."""

import os
import re
import time

DEFAULT_WAREHOUSE = "Serverless Starter Warehouse"


def query_table(
    table: str, query: str, warehouse: str = DEFAULT_WAREHOUSE
) -> list[list[str | None]] | None:
    """Substitute a validated identifier into a trusted query. None means first-run bootstrap."""
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.sql import StatementState

    if not re.fullmatch(r"[\w`]+(\.[\w`]+){0,2}", table):
        raise SystemExit(f"Not a valid table name: {table!r}")
    w = WorkspaceClient()
    warehouse_id = os.environ.get("DATABRICKS_WAREHOUSE_ID") or next(
        (wh.id for wh in w.warehouses.list() if wh.name == warehouse), None
    )
    if warehouse_id is None:
        raise SystemExit(f"SQL warehouse {warehouse!r} not found")
    api = w.statement_execution
    resp = api.execute_statement(
        warehouse_id=warehouse_id, statement=query.format(table=table), wait_timeout="50s"
    )
    while resp.status.state in (StatementState.PENDING, StatementState.RUNNING):
        time.sleep(2)
        resp = api.get_statement(resp.statement_id)
    if resp.status.state != StatementState.SUCCEEDED:
        message = resp.status.error.message if resp.status.error else str(resp.status.state)
        if "TABLE_OR_VIEW_NOT_FOUND" in message or "SCHEMA_NOT_FOUND" in message:
            return None
        raise RuntimeError(f"Query on {table} failed: {message}")
    rows = []
    chunk = resp.result
    while chunk is not None:
        rows.extend(chunk.data_array or [])
        if chunk.next_chunk_index is None:
            break
        chunk = api.get_statement_result_chunk_n(resp.statement_id, chunk.next_chunk_index)
    return rows
