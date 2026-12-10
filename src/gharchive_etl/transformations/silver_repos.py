"""Silver: the repo fetch log, and repo attribute history as a Type 2 slowly changing dimension."""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from repo_projection import (
    FETCH_REQUIRED,
    SNAPSHOT_REQUIRED,
    TRACKED_ATTRIBUTES,
    project_fetches,
    project_snapshots,
)


@dp.table(
    comment=(
        "One row per GitHub API fetch attempt: outcome, ETag and repo metrics. Source for "
        "availability, ETags and daily metric snapshots."
    ),
    cluster_by=["repo_id"],
    table_properties={"quality": "silver"},
)
@dp.expect_all_or_drop(FETCH_REQUIRED)
@dp.expect("known_http_status", "http_status IN (200, 304, 403, 404, 451)")
def silver_repo_fetches():
    return project_fetches(spark.readStream.table("bronze_repos"))


@dp.temporary_view(comment="Successful fetches only: the snapshots that feed repo history.")
@dp.expect_all_or_drop(SNAPSHOT_REQUIRED)
def repo_snapshots():
    return project_snapshots(spark.readStream.table("bronze_repos"))


dp.create_streaming_table(
    name="silver_repo_history",
    comment=(
        "Repo attributes over time (SCD Type 2): one row per version, valid from __START_AT "
        "until __END_AT (null = current version)."
    ),
    table_properties={"quality": "silver"},
)

dp.create_auto_cdc_flow(
    target="silver_repo_history",
    source="repo_snapshots",
    keys=["repo_id"],
    sequence_by=F.col("fetched_at"),
    stored_as_scd_type="2",
    track_history_column_list=TRACKED_ATTRIBUTES,
)
