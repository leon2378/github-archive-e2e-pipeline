"""Immutable ingestion plans and outcomes. Source hours are UTC calendar hours."""

from pyspark import pipelines as dp


@dp.table(comment="Planned GH Archive hours and their observed landing outcomes.")
def archive_hour_attempts():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .schema(
            "source_hour STRING, checked_at TIMESTAMP, status STRING, "
            "rows_written BIGINT, continuous BOOLEAN"
        )
        .load(spark.conf.get("gharchive.hour_audit_path"))
    )
