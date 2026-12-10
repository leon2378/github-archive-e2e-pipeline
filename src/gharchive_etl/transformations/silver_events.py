"""Silver: typed, flattened and validated events. Every dbt model reads from this table."""

from event_projection import REQUIRED, project_events
from pyspark import pipelines as dp

# Unknown types are kept but flagged, so a new GitHub event type is a warning, not lost data.
KNOWN_EVENT_TYPES = [
    "CommitCommentEvent",
    "CreateEvent",
    "DeleteEvent",
    "DiscussionEvent",
    "ForkEvent",
    "GollumEvent",
    "IssueCommentEvent",
    "IssuesEvent",
    "MemberEvent",
    "PublicEvent",
    "PullRequestEvent",
    "PullRequestReviewCommentEvent",
    "PullRequestReviewEvent",
    "PullRequestReviewThreadEvent",
    "PushEvent",
    "ReleaseEvent",
    "SponsorshipEvent",
    "WatchEvent",
]
KNOWN_TYPES_SQL = ", ".join(f"'{t}'" for t in KNOWN_EVENT_TYPES)


@dp.table(
    comment="One row per GitHub event with typed columns. Source for all gold models.",
    cluster_by=["event_date", "event_type"],
    table_properties={"quality": "silver"},
)
@dp.expect_all_or_drop(REQUIRED)
@dp.expect("known_event_type", f"event_type IN ({KNOWN_TYPES_SQL})")
def silver_events():
    return project_events(spark.readStream.table("bronze_events"))
