from datetime import UTC, datetime, timedelta

from databricks.sdk.service.jobs import BaseRun
from verify_ingestion_schedule import report_recent_workers

NOW = datetime(2026, 12, 12, 10, tzinfo=UTC)


def job(trigger, hours_ago, result="SUCCESS"):
    return BaseRun.from_dict(
        {
            "start_time": int((NOW - timedelta(hours=hours_ago)).timestamp() * 1000),
            "trigger": trigger,
            "state": {"result_state": result} if result else {},
        }
    )


def test_each_path_reports_only_its_latest_completed_worker(capsys):
    runs = [
        job("ONE_TIME", 0, "FAILED"),
        job("RUN_JOB_TASK", 1),
        job("PERIODIC", 7),
        job("RUN_JOB_TASK", 13, "SUCCESS_WITH_FAILURES"),
    ]
    report_recent_workers(runs, NOW)
    output = capsys.readouterr().out
    assert output.count("finished with SUCCESS.") == 2
    assert "Intraday worker started 2026-12-12T09:00:00+00:00" in output
    assert "Daily worker started 2026-12-12T03:00:00+00:00" in output
    assert "::warning::" not in output


def test_daily_success_cannot_hide_partial_intraday_failure(capsys):
    runs = [job("PERIODIC", 1), job("RUN_JOB_TASK", 7, "SUCCESS_WITH_FAILURES")]
    report_recent_workers(runs, NOW)
    output = capsys.readouterr().out
    assert "::warning::Latest Intraday worker returned SUCCESS_WITH_FAILURES" in output
    assert output.count("::warning::") == 1


def test_stale_missing_and_unknown_results_are_visible(capsys):
    report_recent_workers([job("RUN_JOB_TASK", 9, None)], NOW)
    output = capsys.readouterr().out
    assert "Intraday worker returned UNKNOWN" in output
    assert "Intraday worker is overdue" in output
    assert "No completed Daily worker" in output
