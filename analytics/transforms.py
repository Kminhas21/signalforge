"""Pure event-time aggregations shared by the streaming job and unit tests."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

WINDOW_DURATION = "5 minutes"
WATERMARK_DELAY = "10 minutes"


def event_type_counts(events: DataFrame) -> DataFrame:
    """Count event types in five-minute event-time tumbling windows."""
    windowed = events.groupBy(F.window("event_time", WINDOW_DURATION), "event_type").count()
    return windowed.select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "event_type",
        "count",
    )


def repository_scores(events: DataFrame) -> DataFrame:
    """Count repository events in five-minute event-time tumbling windows."""
    return (
        events.where(F.col("repo").isNotNull())
        .groupBy(F.window("event_time", WINDOW_DURATION), "repo")
        .count()
        .select(
            F.col("window.start").alias("window_start"),
            "repo",
            F.col("count").alias("score"),
        )
    )


def trending_repositories(events: DataFrame, top_n: int) -> DataFrame:
    """Select deterministic top-N repositories for each event-time window."""
    if top_n < 1:
        raise ValueError("top_n must be positive")
    scores = repository_scores(events)
    rank = Window.partitionBy("window_start").orderBy(F.desc("score"), F.asc("repo"))
    return (
        scores.withColumn("rank", F.row_number().over(rank))
        .where(F.col("rank") <= top_n)
        .drop("rank")
    )


def stateful_metrics(events: DataFrame) -> DataFrame:
    """Produce the single stateful stream consumed by the JDBC sink.

    Each event becomes one event-type metric and, when it has a repository, one
    repository-score metric. Grouping those metric rows before ``foreachBatch``
    keeps the counts in Structured Streaming state across microbatches.
    """
    event_types = events.select(
        "event_time",
        F.lit("event_type_count").alias("metric_kind"),
        F.col("event_type").alias("metric_key"),
    )
    repositories = events.where(F.col("repo").isNotNull()).select(
        "event_time",
        F.lit("repository_score").alias("metric_kind"),
        F.col("repo").alias("metric_key"),
    )
    return (
        event_types.unionByName(repositories)
        .groupBy(F.window("event_time", WINDOW_DURATION), "metric_kind", "metric_key")
        .count()
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "metric_kind",
            "metric_key",
            F.col("count").alias("value"),
        )
    )
