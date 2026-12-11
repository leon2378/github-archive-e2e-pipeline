"""Read back the two production schedules and the parameters sent to their shared worker."""

import json
import sys
from datetime import UTC, datetime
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
    for run in islice(client.jobs.list_runs(job_id=worker_id, completed_only=True), 12):
        if run.trigger and run.trigger.value == "PERIODIC":
            started = datetime.fromtimestamp(run.start_time / 1000, UTC).isoformat()
            duration = (run.end_time - run.start_time) / 1000
            print(
                f"Scheduled run {run.run_id} at {started}: "
                f"{run.state.result_state.value}, {duration:.1f}s"
            )
            break


if __name__ == "__main__":
    verify(WorkspaceClient(), json.load(sys.stdin)["resources"])
