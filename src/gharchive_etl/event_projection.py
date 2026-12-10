"""Project bronze GH Archive rows into the silver event columns used by Lakeflow."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# Lakeflow drops rows failing these rules and records the counts in its event log.
REQUIRED = {
    "valid_event_id": "event_id IS NOT NULL",
    "valid_event_type": "event_type IS NOT NULL",
    "valid_created_at": "created_at IS NOT NULL",
    "valid_repo": "repo_id IS NOT NULL AND repo_name IS NOT NULL",
}


def project_events(events: DataFrame) -> DataFrame:
    raw_time = F.trim(F.col("created_at"))
    # An unzoned archive clock is UTC. Leave explicit offsets and fractional seconds intact.
    clock = r"[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?"
    zoned_time = F.regexp_replace(raw_time, f"({clock})$", "$1Z")
    events = events.withColumn("_source_time", F.when(raw_time.rlike(clock), zoned_time))
    instant = F.expr("try_cast(_source_time AS TIMESTAMP_LTZ)")
    # Unix seconds give UTC buckets even when two UTC hours share a local daylight-saving hour.
    seconds = F.unix_seconds(instant)
    day = F.floor(seconds / 86_400).cast("int")
    hour = F.pmod(F.floor(seconds / 3_600), F.lit(24)).cast("int")
    return events.select(
        F.col("id").alias("event_id"),
        F.col("type").alias("event_type"),
        F.get_json_object("payload", "$.action").alias("action"),
        instant.alias("created_at"),
        F.date_from_unix_date(day).alias("event_date"),
        hour.alias("event_hour"),
        F.col("actor.id").alias("actor_id"),
        F.col("actor.login").alias("actor_login"),
        F.coalesce(F.col("actor.login").endswith("[bot]"), F.lit(False)).alias("is_bot"),
        F.col("repo.id").alias("repo_id"),
        F.col("repo.name").alias("repo_name"),
        F.split("repo.name", "/")[0].alias("repo_owner"),
        F.col("org.login").alias("org_login"),
        F.col("payload").alias("payload_json"),
        "_source_file",
        "_ingested_at",
    )
