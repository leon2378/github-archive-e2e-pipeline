import gzip
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from pathlib import Path

import orjson
import pytest

from ingestion import gharchive


@pytest.fixture
def offline_download(monkeypatch):
    # These orchestration tests replace download() itself and need no network transport.
    monkeypatch.setattr(gharchive.httpx, "Client", lambda **kwargs: nullcontext())


def make_event(**overrides) -> dict:
    event = {
        "id": "1",
        "type": "WatchEvent",
        "created_at": "2026-09-01T05:03:07Z",
        "public": True,
        "actor": {"id": 7, "login": "octocat", "avatar_url": "https://avatars.example/7"},
        "repo": {"id": 42, "name": "octo/hello", "url": "https://api.github.com/repos/octo/hello"},
        "org": {"id": 9, "login": "octo", "avatar_url": "https://avatars.example/9"},
        "payload": {"action": "started"},
    }
    return event | overrides


def write_gz(path: Path, lines: list[bytes]) -> None:
    with gzip.open(path, "wb") as f:
        f.write(b"\n".join(lines) + b"\n")


def read_gz(path: Path) -> list[dict]:
    with gzip.open(path, "rb") as f:
        return [orjson.loads(line) for line in f]


def test_hour_key_is_not_zero_padded():
    assert gharchive.hour_key(datetime(2026, 9, 1, 7, tzinfo=UTC)) == "2026-09-01-7"
    assert gharchive.hour_key(datetime(2026, 9, 1, 17, tzinfo=UTC)) == "2026-09-01-17"


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("2026-09-01T05", datetime(2026, 9, 1, 5, tzinfo=UTC)),
        ("2026-09-01", datetime(2026, 9, 1, 0, tzinfo=UTC)),
        ("2026-09-01T05:59:59", datetime(2026, 9, 1, 5, tzinfo=UTC)),
        ("2026-09-01T05:30:00+02:00", datetime(2026, 9, 1, 3, tzinfo=UTC)),
    ],
)
def test_parse_hour_floors_to_a_utc_hour(value, expected):
    assert gharchive.parse_hour(value) == expected


def test_hours_between_is_half_open_and_crosses_days():
    hours = gharchive.hours_between(
        datetime(2026, 9, 1, 22, tzinfo=UTC), datetime(2026, 9, 2, 1, tzinfo=UTC)
    )
    assert [gharchive.hour_key(h) for h in hours] == [
        "2026-09-01-22",
        "2026-09-01-23",
        "2026-09-02-0",
    ]


def test_slim_event_keeps_envelope_and_scalar_payload_fields():
    raw = make_event(
        type="PullRequestEvent",
        payload={
            "action": "opened",
            "number": 12,
            "pull_request": {"title": "a large nested object"},
            "labels": ["bug"],
            "assignee": None,
        },
    )
    assert gharchive.slim_event(raw) == {
        "id": "1",
        "type": "PullRequestEvent",
        "created_at": "2026-09-01T05:03:07Z",
        "public": True,
        "actor": {"id": 7, "login": "octocat"},
        "repo": {"id": 42, "name": "octo/hello"},
        "org": {"id": 9, "login": "octo"},
        "payload": {"action": "opened", "number": 12},
    }


def test_slim_event_without_org_or_payload():
    raw = make_event(payload=None)
    del raw["org"]
    slim = gharchive.slim_event(raw)
    assert slim["org"] is None
    assert slim["payload"] == {}


def test_slim_archive_preserves_the_historical_pr_merge_flag(tmp_path):
    fixture = Path(__file__).parent / "fixtures" / "pull_request_events.jsonl"
    source = tmp_path / "raw.json.gz"
    target = tmp_path / "landed.json.gz"
    write_gz(source, fixture.read_bytes().splitlines())

    assert gharchive.slim_file(source, target) == gharchive.SlimStats(events_in=3, events_out=3)
    assert [row["payload"] for row in read_gz(target)] == [
        {"action": "merged", "number": 10},
        {"action": "closed", "number": 11, "pull_request_merged": True},
        {"action": "closed", "number": 12, "pull_request_merged": False},
    ]


def test_slim_file_filters_event_types_and_skips_bad_lines(tmp_path):
    src, dst = tmp_path / "raw.json.gz", tmp_path / "slim.json.gz"
    write_gz(
        src,
        [
            orjson.dumps(make_event(id="1")),
            b"{not valid json",
            orjson.dumps(make_event(id="2", type="PushEvent")),
        ],
    )

    stats = gharchive.slim_file(src, dst, event_types=frozenset({"WatchEvent"}))

    assert stats == gharchive.SlimStats(events_in=2, events_out=1, bad_lines=1)
    assert [e["id"] for e in read_gz(dst)] == ["1"]


def test_run_uploads_new_hours_and_skips_existing_and_unpublished(
    tmp_path, monkeypatch, offline_download
):
    volume = tmp_path / "volume"
    hours = gharchive.hours_between(
        datetime(2026, 9, 1, 0, tzinfo=UTC), datetime(2026, 9, 1, 3, tzinfo=UTC)
    )
    # Hour 0 was loaded by an earlier run; hour 2 isn't published on GH Archive yet.
    existing = volume / "events/2026-09-01/2026-09-01-0.json.gz"
    existing.parent.mkdir(parents=True)
    existing.write_bytes(b"loaded earlier")

    def fake_download(client, key, dst):
        if key == "2026-09-01-2":
            return False
        write_gz(dst, [orjson.dumps(make_event(id=key))])
        return True

    monkeypatch.setattr(gharchive, "download", fake_download)

    counts = gharchive.run(hours, gharchive.LocalSink(volume), workers=2)

    assert counts == {"skipped": 1, "uploaded": 1, "missing": 1}
    assert existing.read_bytes() == b"loaded earlier"
    uploaded = read_gz(volume / "events/2026-09-01/2026-09-01-1.json.gz")
    assert [e["id"] for e in uploaded] == ["2026-09-01-1"]
    [plan] = (volume / "archive_hours").glob("*-plan.json")
    [outcomes] = (volume / "archive_hours").glob("*-outcomes.json")
    assert len(plan.read_text().splitlines()) == 3
    audit = {r["status"]: r for r in map(orjson.loads, outcomes.read_bytes().splitlines())}
    assert audit["uploaded"]["rows_written"] == 1
    assert audit["missing"]["source_hour"] == "2026-09-01 02:00:00"
    assert audit["skipped"]["rows_written"] is None


def test_scheduled_run_repairs_an_old_gap_without_expanding_the_monitored_period(
    tmp_path, monkeypatch, offline_download
):
    def queue(table, query):
        assert table == "cat.gold.ops_archive_hours" and "limit 1" in query
        return [["2024-01-01 05:00:00"]]

    def download(client, key, dst):
        write_gz(dst, [orjson.dumps(make_event(id=key))])
        return True

    monkeypatch.setattr(gharchive, "query_table", queue)
    monkeypatch.setattr(gharchive, "download", download)
    args = [
        "--output-dir",
        str(tmp_path),
        "--lookback-hours",
        "1",
        "--repair-table",
        "cat.gold.ops_archive_hours",
        "--repair-limit",
        "1",
    ]
    assert gharchive.main(args) == 0
    [plan] = (tmp_path / "archive_hours").glob("*-plan.json")
    rows = list(map(orjson.loads, plan.read_bytes().splitlines()))
    assert len(rows) == 2
    assert {r["source_hour"] for r in rows if not r["continuous"]} == {"2024-01-01 05:00:00"}
    assert (tmp_path / "events/2024-01-01/2024-01-01-5.json.gz").exists()


def test_publication_grace_and_overdue_backfill_exit_codes(tmp_path, offline_download, monkeypatch):
    monkeypatch.setattr(gharchive, "download", lambda *args: False)
    end = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    for stop, code in [(end, 0), (end - timedelta(days=5), 1)]:
        assert (
            gharchive.main(
                [
                    "--output-dir",
                    str(tmp_path),
                    "--start",
                    (stop - timedelta(hours=1)).isoformat(),
                    "--end",
                    stop.isoformat(),
                ]
            )
            == code
        )
    outcomes = [
        orjson.loads(p.read_bytes())["status"]
        for p in (tmp_path / "archive_hours").glob("*-outcomes.json")
    ]
    assert sorted(outcomes) == ["missing", "overdue"]
