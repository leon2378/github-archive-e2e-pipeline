"""Enrich repos with metadata from the GitHub REST API and land it in a Unity Catalog volume.

Which repos to fetch is decided in dbt (the `ops_repo_enrichment_queue` model). This job works
through that queue: it reads the top rows, fetches each repo, and checkpoints gzipped NDJSON batches
for same-day repair. Terminal outcomes include unavailable repos. Transient errors remain eligible
for a retry.

- Conditional requests: when the queue has a repo's ETag, the request sends If-None-Match. A 304
  reply means nothing changed, and GitHub doesn't count it against the rate limit.
- Repos are fetched by their immutable GitHub ID. Deleted or private repos (404) and blocked repos
  (403/451) are recorded with their status.
- The job watches `x-ratelimit-remaining` and stops early when quota runs low, leaving the rest
  of the queue for the next run.

Usage:
    python -m ingestion.github_repos                              # queue from Databricks
    python -m ingestion.github_repos --max-requests 50
    python -m ingestion.github_repos --queue-file q.jsonl --output-dir data   # fully local
"""

from __future__ import annotations

import argparse
import gzip
import logging
import os
import tempfile
import time
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from io import BytesIO
from itertools import batched
from pathlib import Path
from uuid import uuid4

import httpx
import orjson

from .sinks import LocalSink, Sink, VolumeSink
from .warehouse import DEFAULT_WAREHOUSE, query_table

log = logging.getLogger("github_repos")

API_URL = "https://api.github.com"
DEFAULT_VOLUME_PATH = "/Volumes/workspace/gharchive_dev/landing"
DEFAULT_QUEUE_TABLE = "workspace.gharchive_dev_gold.ops_repo_enrichment_queue"
STATUS_NAMES = {200: "ok", 304: "not_modified", 403: "blocked", 404: "not_found", 451: "blocked"}
CHECKPOINT_SIZE = 50


@dataclass(frozen=True)
class QueueItem:
    repo_id: int
    repo_name: str
    etag: str | None = None


class RateLimited(Exception):
    """GitHub says we're out of quota (primary or secondary rate limit)."""


# --- Queue --------------------------------------------------------------------------------------


def read_queue_file(path: Path, limit: int) -> list[QueueItem]:
    """Read a queue from a JSON-lines file with repo_id, repo_name and optional etag."""
    items = []
    with path.open("rb") as f:
        for line in f:
            if line.strip():
                row = orjson.loads(line)
                items.append(QueueItem(int(row["repo_id"]), row["repo_name"], row.get("etag")))
    return items[:limit]


def read_queue_table(table: str, limit: int, warehouse: str) -> list[QueueItem] | None:
    """Read the top of the queue table through a SQL warehouse. None if the table doesn't exist."""
    sql = f"select repo_id, repo_name, etag from {{table}} order by priority limit {int(limit)}"
    rows = query_table(table, sql, warehouse)
    if rows is None:
        return None
    return [QueueItem(int(repo_id), name, etag or None) for repo_id, name, etag in rows]


# --- Transform ----------------------------------------------------------------------------------


def slim_repo(repo: dict) -> dict:
    """Keep the repo attributes and metrics the models use; drop URLs and nested API objects."""
    owner = repo.get("owner") or {}
    license_ = repo.get("license") or {}
    parent = repo.get("parent") or {}
    return {
        "id": repo.get("id"),
        "full_name": repo.get("full_name"),
        "owner_login": owner.get("login"),
        "owner_type": owner.get("type"),
        "description": repo.get("description"),
        "homepage": repo.get("homepage") or None,
        "language": repo.get("language"),
        "topics": repo.get("topics") or [],
        "license_spdx_id": license_.get("spdx_id"),
        "is_fork": repo.get("fork"),
        "parent_full_name": parent.get("full_name"),
        "is_archived": repo.get("archived"),
        "is_disabled": repo.get("disabled"),
        "is_template": repo.get("is_template"),
        "visibility": repo.get("visibility"),
        "default_branch": repo.get("default_branch"),
        "size_kb": repo.get("size"),
        "stargazers_count": repo.get("stargazers_count"),
        "forks_count": repo.get("forks_count"),
        "open_issues_count": repo.get("open_issues_count"),
        "subscribers_count": repo.get("subscribers_count"),
        "created_at": repo.get("created_at"),
        "updated_at": repo.get("updated_at"),
        "pushed_at": repo.get("pushed_at"),
    }


# --- Extract ------------------------------------------------------------------------------------


def clean_token(value: str | None) -> str | None:
    """Drop whitespace and control characters from a token, or return None if nothing is left.

    Pasting into a hidden prompt can add invisible characters (a NUL or ^V), which GitHub rejects
    with a 400. Real tokens are printable ASCII, so this never changes a valid one.
    """
    cleaned = "".join(ch for ch in value or "" if ch.isprintable()).strip()
    return cleaned or None


def make_client(token: str | None, transport: httpx.BaseTransport | None = None) -> httpx.Client:
    headers = {
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "github-archive-e2e-pipeline",
    }
    if token:
        headers["Authorization"] = f"Bearer {token}"
    return httpx.Client(
        base_url=API_URL,
        headers=headers,
        timeout=httpx.Timeout(30.0, connect=10.0),
        follow_redirects=True,  # renamed repos answer with a 301 to their new location
        transport=transport,
    )


def _is_rate_limited(resp: httpx.Response) -> bool:
    # A 403 can also mean "this repo is blocked", so only treat it as a rate limit when GitHub
    # says so: quota exhausted, a retry-after header, or a secondary-limit message in the body.
    return resp.status_code == 429 or (
        resp.status_code == 403
        and (
            resp.headers.get("retry-after") is not None
            or resp.headers.get("x-ratelimit-remaining") == "0"
            or "rate limit" in resp.text.lower()
        )
    )


def fetch_repo(client: httpx.Client, item: QueueItem, attempts: int = 3) -> httpx.Response:
    """GET one repo, retrying transient failures. Raises RateLimited when out of quota."""
    headers = {"If-None-Match": item.etag} if item.etag else {}
    for attempt in range(1, attempts + 1):
        try:
            resp = client.get(f"/repositories/{item.repo_id}", headers=headers)
        except httpx.TransportError as exc:
            if attempt == attempts:
                raise
            log.warning("%s: %s - retrying", item.repo_name, exc)
            time.sleep(2**attempt)
            continue
        if _is_rate_limited(resp):
            retry_header = resp.headers.get("retry-after", "")
            retry_after = int(retry_header) if retry_header.isdecimal() else 0
            if 0 < retry_after <= 60 and attempt < attempts:
                log.warning("Secondary rate limit, waiting %ss", retry_after)
                time.sleep(retry_after)
                continue
            raise RateLimited(f"rate limited (retry-after={retry_after or 'n/a'})")
        if resp.status_code >= 500 and attempt < attempts:
            log.warning("%s: HTTP %s - retrying", item.repo_name, resp.status_code)
            time.sleep(2**attempt)
            continue
        return resp
    raise AssertionError("unreachable")


def to_record(item: QueueItem, resp: httpx.Response, fetched_at: str) -> dict:
    return {
        "repo_id": item.repo_id,
        "requested_name": item.repo_name,
        "fetched_at": fetched_at,
        "http_status": resp.status_code,
        "etag": resp.headers.get("etag") or item.etag,
        "repo": slim_repo(resp.json()) if resp.status_code == 200 else None,
    }


def run(
    items: Iterable[QueueItem],
    client: httpx.Client,
    max_requests: int = 900,
    reserve: int = 25,
) -> tuple[list[dict], Counter[str]]:
    """Fetch repos one at a time (GitHub asks for serial requests) until the queue or quota ends.

    `max_requests` caps quota-consuming calls; 304s are free and don't count toward it.
    """
    records: list[dict] = []
    counts: Counter[str] = Counter()
    spent = 0
    for item in items:
        if spent >= max_requests:
            counts["deferred_cap"] += 1
            continue
        try:
            resp = fetch_repo(client, item)
        except RateLimited as exc:
            log.warning("Stopping: %s. The rest of the queue waits for the next run.", exc)
            counts["stopped_rate_limited"] += 1
            break
        except httpx.HTTPError as exc:
            log.error("%s: %s", item.repo_name, exc)
            counts["error"] += 1
            continue

        fetched_at = datetime.now(UTC).isoformat(timespec="microseconds")
        status = STATUS_NAMES.get(resp.status_code, "error")
        if resp.status_code != 304:
            spent += 1
        if status == "error":
            log.error("%s: unexpected HTTP %s", item.repo_name, resp.status_code)
        else:
            record = to_record(item, resp, fetched_at)
            if status == "ok" and record["repo"]["id"] != item.repo_id:
                log.error(
                    "Requested repo ID %s, GitHub returned %s", item.repo_id, record["repo"]["id"]
                )
                status = "error"
            else:
                records.append(record)
        counts[status] += 1

        remaining = resp.headers.get("x-ratelimit-remaining")
        if remaining is not None and int(remaining) <= reserve:
            log.warning("Only %s requests left this hour; stopping early.", remaining)
            counts["stopped_low_quota"] += 1
            break
    return records, counts


# --- Load ---------------------------------------------------------------------------------------


def write_ndjson_gz(records: list[dict], path: Path) -> None:
    with gzip.open(path, "wb", compresslevel=6) as f:
        for record in records:
            f.write(orjson.dumps(record, option=orjson.OPT_APPEND_NEWLINE))


def target_path(now: datetime) -> str:
    return f"repos/{now:%Y-%m-%d}/repos-{now:%Y%m%dT%H%M%SZ}-{uuid4().hex}.json.gz"


def completed_today(sink: Sink, started: datetime) -> tuple[set[int], int]:
    """Read durable outcomes, including files produced before per-repo resume was introduced."""
    completed = set()
    spent = 0
    for path in sink.files(f"repos/{started:%Y-%m-%d}"):
        if not (Path(path).name.startswith("repos-") and path.endswith(".json.gz")):
            continue
        with gzip.GzipFile(fileobj=BytesIO(sink.read(path))) as stream:
            for line in stream:
                row = orjson.loads(line)
                if row["http_status"] in STATUS_NAMES:
                    # Older name-based requests could resolve to a different repository.
                    returned_id = (row.get("repo") or {}).get("id")
                    completed.add(returned_id if returned_id is not None else row["repo_id"])
                    spent += row["http_status"] != 304
    return completed, spent


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument(
        "--queue-table",
        default=os.environ.get("ENRICHMENT_QUEUE_TABLE", DEFAULT_QUEUE_TABLE),
        help=f"dbt queue model to read. Default: {DEFAULT_QUEUE_TABLE}",
    )
    parser.add_argument("--queue-file", type=Path, help="Read the queue from a JSON-lines file.")
    parser.add_argument("--warehouse", default=DEFAULT_WAREHOUSE, help="SQL warehouse name.")
    parser.add_argument("--limit", type=int, default=1500, help="Max queue rows to read.")
    parser.add_argument(
        "--max-requests",
        type=int,
        default=900,
        help="Max quota-consuming API calls for this UTC day's queue.",
    )
    parser.add_argument(
        "--volume-path",
        default=os.environ.get("LANDING_VOLUME_PATH", DEFAULT_VOLUME_PATH),
        help=f"Unity Catalog volume to upload to. Default: {DEFAULT_VOLUME_PATH}",
    )
    parser.add_argument("--output-dir", type=Path, help="Write locally instead of Databricks.")
    parser.add_argument(
        "--force",
        action="store_true",
        help="Recheck completed repos and use a fresh request budget.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", force=True
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)

    sink: Sink = LocalSink(args.output_dir) if args.output_dir else VolumeSink(args.volume_path)
    started = datetime.now(UTC)
    completed, spent = (set(), 0) if args.force else completed_today(sink, started)
    budget = args.max_requests - spent
    if budget <= 0:
        log.info("Daily enrichment budget used; %d repos already completed.", len(completed))
        return 0

    if args.queue_file:
        items = read_queue_file(args.queue_file, args.limit)
    else:
        items = read_queue_table(args.queue_table, args.limit, args.warehouse)
        if items is None:
            log.warning(
                "Queue %s doesn't exist yet (built by the daily dbt run).", args.queue_table
            )
            return 0
    items = [item for item in items if item.repo_id not in completed]
    if not items:
        log.info("No unfinished repos in the queue.")
        return 0

    token = clean_token(os.environ.get("GITHUB_TOKEN"))
    if not token:
        log.warning("GITHUB_TOKEN not set: unauthenticated requests are limited to 60/hour.")

    log.info("Resuming %d queued repos, remaining budget %d", len(items), budget)
    counts: Counter[str] = Counter()
    with make_client(token) as client, tempfile.TemporaryDirectory() as tmp:
        local = Path(tmp) / "repos.json.gz"
        for batch in batched(items, CHECKPOINT_SIZE):
            records, outcomes = run(batch, client, max_requests=budget)
            if records:
                write_ndjson_gz(records, local)
                sink.put(local, target_path(started))
            counts.update(outcomes)
            budget -= sum(outcomes[k] for k in ("ok", "not_found", "blocked", "error"))
            if budget <= 0 or outcomes["stopped_rate_limited"] or outcomes["stopped_low_quota"]:
                break
    log.info("Results: %s", dict(counts))
    return int(counts["error"] > 0)


if __name__ == "__main__":
    raise SystemExit(main())
