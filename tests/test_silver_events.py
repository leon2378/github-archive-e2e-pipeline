"""Exercise the silver projection on a real Spark JVM, including the Lakeflow drop predicates."""

from datetime import UTC, date, datetime

import pytest
from event_projection import REQUIRED, project_events
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BRONZE_SCHEMA = """
    id STRING, type STRING, created_at STRING, payload STRING,
    actor STRUCT<id:BIGINT, login:STRING>, repo STRUCT<id:BIGINT, name:STRING>,
    org STRUCT<login:STRING>, _source_file STRING, _ingested_at TIMESTAMP
"""


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    session = (
        SparkSession.builder.master("local[2]")
        .appName("gharchive-silver-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("spark-warehouse")))
        .getOrCreate()
    )
    yield session
    session.stop()


def bronze_event(label, **fields):
    return {
        "id": label,
        "type": "WatchEvent",
        "created_at": "2026-01-01T00:00:00Z",
        "payload": '{"action":"started"}',
        "actor": {"id": 7, "login": "example[bot]"},
        "repo": {"id": 42, "name": "demo/repo"},
        "org": None,
        "_source_file": label,
        "_ingested_at": datetime(2026, 1, 2, tzinfo=UTC),
        **fields,
    }


def test_malformed_events_reach_the_drop_rules_without_aborting_valid_rows(spark):
    source = [
        bronze_event("valid"),
        bronze_event("new-type", type="FutureEvent", actor=None, payload=None),
        bronze_event("invalid-date", created_at="2026-02-30T08:00:00Z"),
        bronze_event("invalid-hour", created_at="2026-01-01T28:00:00Z"),
        bronze_event("no-clock", created_at="2026-01-01"),
        bronze_event("nonsense", created_at="broken"),
        bronze_event("no-time", created_at=None),
        bronze_event("no-id", id=None),
        bronze_event("no-type", type=None),
        bronze_event("no-repo", repo=None),
        bronze_event("no-repo-id", repo={"id": None, "name": "demo/repo"}),
        bronze_event("no-repo-name", repo={"id": 42, "name": None}),
    ]
    frame = project_events(spark.createDataFrame(source, BRONZE_SCHEMA))
    checked = frame.withColumn("accepted", F.expr(" AND ".join(REQUIRED.values())))
    rows = {row._source_file: row for row in checked.collect()}
    assert {label for label, row in rows.items() if row.accepted} == {"valid", "new-type"}
    for label in ("invalid-date", "invalid-hour", "no-clock", "nonsense", "no-time"):
        row = rows[label]
        assert (row.created_at, row.event_date, row.event_hour) == (None, None, None)
    assert (rows["valid"].action, rows["valid"].is_bot, rows["valid"].repo_owner) == (
        "started",
        True,
        "demo",
    )
    assert (rows["new-type"].action, rows["new-type"].is_bot) == (None, False)


@pytest.mark.parametrize("zone", ["UTC", "America/Los_Angeles", "Australia/Sydney"])
def test_event_buckets_use_the_utc_instant_in_every_session(spark, zone):
    session = spark.newSession()
    session.conf.set("spark.sql.session.timeZone", zone)
    cases = [
        ("2026-01-01T00:00:00.123456Z", date(2026, 1, 1), 0),
        ("2026-01-01T00:15:00+02:00", date(2025, 12, 31), 22),
        ("2025-12-31T22:30:00-05:00", date(2026, 1, 1), 3),
        ("2026-06-01 23:59:59", date(2026, 6, 1), 23),
        ("2026-11-01T08:30:00Z", date(2026, 11, 1), 8),
        ("2026-11-01T09:30:00Z", date(2026, 11, 1), 9),
    ]
    events = [bronze_event(raw, created_at=raw) for raw, _, _ in cases]
    frame = project_events(session.createDataFrame(events, BRONZE_SCHEMA))
    rows = frame.select(
        "event_id", "event_date", "event_hour", F.unix_micros("created_at").alias("micros")
    ).collect()
    assert {r.event_id: (r.event_date, r.event_hour) for r in rows} == {
        raw: (day, hour) for raw, day, hour in cases
    }
    midnight = next(r for r in rows if r.event_id == cases[0][0])
    jan_1_utc = int(datetime(2026, 1, 1, tzinfo=UTC).timestamp())
    assert midnight.micros == jan_1_utc * 1_000_000 + 123_456
