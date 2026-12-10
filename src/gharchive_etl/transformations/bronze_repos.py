"""Bronze: GitHub API fetch records as landed by ingestion/github_repos.py, via Auto Loader."""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from repo_schema import FETCH_SCHEMA

REPOS_LANDING_PATH = spark.conf.get("gharchive.repos_landing_path")


@dp.table(
    comment="Raw GitHub API fetch records, one row per attempt (200, 304, 404, ...). Append-only.",
    table_properties={"quality": "bronze"},
)
def bronze_repos():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("rescuedDataColumn", "_rescued_data")
        .schema(FETCH_SCHEMA)
        .load(REPOS_LANDING_PATH)
        .select(
            "*",
            F.col("_metadata.file_path").alias("_source_file"),
            F.current_timestamp().alias("_ingested_at"),
        )
    )
