"""Read back the two production schedules and the parameters sent to their shared worker."""

import json
import sys
from datetime import UTC, datetime, timedelta
from itertools import islice

from databricks.sdk import WorkspaceClient


def verify(client, resources):
    jobs = resources["jobs"]
    worker_id = int(jobs["gharchive_daily"]["id"])
    worker = client.jobs.get(worker_id).settings
    intraday = client.jobs.get(int(jobs["gharchive_intraday"]["id"])).settings
    for job, cron in [(worker, "0 0 3 * * ?"), (intraday, "0 0 9,15,21 * * ?")]:
        assert job.schedule.quartz_cron_expression == cron, job.name
        assert job.schedule.timezone_id == "UTC" and job.schedule.pause_status.value == "UNPAUSED"
        assert job.max_concurrent_runs == 1 and job.queue.enabled, job.name
    defaults = {item.name: item.default for item in worker.parameters}
    assert defaults["refresh_mode"] == "daily", defaults
    (dispatch,) = intraday.tasks
    call = dispatch.run_job_task
    assert call.job_id == worker_id and call.job_parameters == {
        "refresh_mode": "intraday",
        "lookback_hours": "12",
        "repair_hours": "0",
    }, call
    tasks = {task.task_key: task for task in worker.tasks}
    for key, outcome in [("dbt_build", "true"), ("dbt_intraday", "false")]:
        (dependency,) = tasks[key].depends_on
        assert (dependency.task_key, dependency.outcome) == ("daily_refresh", outcome), key
    assert {dep.task_key for dep in tasks["refresh_dashboard"].depends_on} == {
        "dbt_refresh_metadata",
        "classify_repo_topics",
    }
    (after_intraday,) = tasks["refresh_intraday_dashboard"].depends_on
    assert after_intraday.task_key == "dbt_intraday"
    print("Verified live job schedules at 03:00, 09:00, 15:00 and 21:00 UTC.")
    report_recent_workers(
        client.jobs.list_runs(job_id=worker_id, completed_only=True), datetime.now(UTC)
    )


def report_recent_workers(runs, now):
    """Check each path separately. An earlier failed run must not block deploying its fix."""
    pending = {"PERIODIC": ("Daily", 24), "RUN_JOB_TASK": ("Intraday", 6)}
    # The Jobs API lists the most recent runs first. Ignore manual runs and older retries.
    for run in islice(runs, 24):
        trigger = run.trigger.value if run.trigger else None
        if trigger not in pending:
            continue
        name, interval = pending.pop(trigger)
        result = run.state.result_state if run.state else None
        status = result.value if result else "UNKNOWN"
        started = datetime.fromtimestamp(run.start_time / 1000, UTC)
        print(f"{name} worker started {started.isoformat()} and finished with {status}.")
        if status != "SUCCESS":
            print(f"::warning::Latest {name} worker returned {status}. Check Pipeline health.")
        # Allow time for the next scheduled worker to queue, finish and report its result.
        if now - started > timedelta(hours=interval + 2):
            print(f"::warning::Latest completed {name} worker is overdue. Check the schedule.")
        if not pending:
            break
    for name, _ in pending.values():
        print(f"::warning::No completed {name} worker found in recent runs.")


if __name__ == "__main__":
    verify(WorkspaceClient(), json.load(sys.stdin)["resources"])
