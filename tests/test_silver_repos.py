"""Exercise the repository projections and the change keys supplied to Lakeflow AUTO CDC."""

from datetime import UTC, datetime

from pyspark.sql import Window
from pyspark.sql import functions as F
from repo_projection import (
    FETCH_REQUIRED,
    SNAPSHOT_REQUIRED,
    TRACKED_ATTRIBUTES,
    project_fetches,
    project_snapshots,
)
from repo_schema import FETCH_SCHEMA


def receipt(day, *, status=200, name="octo/old", queued_id=7, repo_id=7, **attrs):
    repo = {
        "id": repo_id,
        "full_name": name,
        "owner_login": name.split("/")[0] if name else None,
        "language": "Python",
        "topics": ["etl", "dbt"],
        "is_archived": False,
        **attrs,
    }
    return {
        "repo_id": queued_id,
        "requested_name": "octo/old",
        "http_status": status,
        "fetched_at": f"2026-11-{day:02}T12:00:00Z",
        "etag": '"v1"',
        "repo": repo if status == 200 else None,
    }


def bronze(spark, rows):
    return spark.createDataFrame(rows, FETCH_SCHEMA).withColumn(
        "_ingested_at", F.lit(None).cast("timestamp")
    )


def accepted(frame, rules):
    return frame.where(" AND ".join(rules.values()))


def test_fetch_log_retains_outcomes_and_uses_returned_identity(spark):
    rows = [receipt(i, status=status) for i, status in enumerate([200, 304, 403, 404, 451, 500], 1)]
    rows[0] = receipt(1, queued_id=97, pushed_at="invalid", stargazers_count=35)
    rows += [receipt(7) | {"fetched_at": "bad-clock"}, receipt(8, status=404, queued_id=None)]
    source = bronze(spark, rows)
    fetches = accepted(project_fetches(source), FETCH_REQUIRED).orderBy("fetched_at").collect()
    assert [r.fetch_outcome for r in fetches] == [
        "ok",
        "not_modified",
        "blocked",
        "not_found",
        "blocked",
        "other",
    ]
    assert (
        fetches[0].repo_id,
        fetches[0].queued_repo_id,
        fetches[0].stargazers_count,
        fetches[0].pushed_at,
    ) == (7, 97, 35, None)
    assert all(r.etag == '"v1"' for r in fetches)
    assert all(r.full_name is None for r in fetches[1:])
    assert [
        (r.repo_id, r.full_name)
        for r in accepted(project_snapshots(source), SNAPSHOT_REQUIRED).collect()
    ] == [(7, "octo/old")]


def test_snapshot_rules_filter_malformed_keys_and_keep_valid_optional_attributes(spark):
    rows = [
        receipt(1, repo_id=None),
        receipt(2, name=None),
        receipt(3) | {"fetched_at": "bad"},
        receipt(4, topics=None, created_at="broken") | {"fetched_at": "2026-11-04T23:00:00+11:00"},
        receipt(5) | {"repo": None},
    ]
    (row,) = (
        accepted(project_snapshots(bronze(spark, rows)), SNAPSHOT_REQUIRED)
        .select(
            "repo_id", "topics", "repo_created_at", F.unix_seconds("fetched_at").alias("instant")
        )
        .collect()
    )
    assert (row.repo_id, row.topics, row.repo_created_at) == (7, [], None)
    assert row.instant == int(datetime(2026, 11, 4, 12, tzinfo=UTC).timestamp())


def test_replays_renames_transfers_and_archival_produce_expected_change_keys(spark):
    initial = receipt(1)
    rows = [
        initial,
        initial,
        receipt(2, topics=["dbt", "etl"], stargazers_count=123, description="new text"),
        receipt(3, status=304),
        receipt(4, name="octo/new"),
        receipt(5, name="octo/new"),
        receipt(6, name="new-owner/new"),
        receipt(7, status=404),
        receipt(8, name="new-owner/new", is_archived=True),
        receipt(9, name="new-owner/new", is_archived=True, language="Rust"),
        receipt(10, repo_id=99, name="octo/old"),
    ]
    snapshots = accepted(project_snapshots(bronze(spark, rows)), SNAPSHOT_REQUIRED)
    ordered = Window.partitionBy("repo_id").orderBy("fetched_at")
    states = snapshots.withColumn("attributes", F.struct(*TRACKED_ATTRIBUTES)).withColumn(
        "previous", F.lag("attributes").over(ordered)
    )
    changes = states.where(~F.col("attributes").eqNullSafe(F.col("previous"))).select(
        "repo_id", F.dayofmonth("fetched_at").alias("day"), "full_name"
    )
    assert [
        (r.repo_id, r.day, r.full_name) for r in changes.orderBy("repo_id", "day").collect()
    ] == [
        (7, 1, "octo/old"),
        (7, 4, "octo/new"),
        (7, 6, "new-owner/new"),
        (7, 8, "new-owner/new"),
        (7, 9, "new-owner/new"),
        (99, 10, "octo/old"),
    ]
