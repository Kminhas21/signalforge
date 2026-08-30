import os
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType
from pyspark.testing import assertDataFrameEqual

from analytics.transforms import event_type_counts, trending_repositories


EVENT_SCHEMA = StructType(
    [
        StructField("event_type", StringType(), False),
        StructField("repo", StringType(), True),
        StructField("event_time", TimestampType(), False),
    ]
)


def test_unit_spark_session_does_not_request_external_connector_packages(
    spark: SparkSession,
) -> None:
    assert "--packages" not in os.environ.get("PYSPARK_SUBMIT_ARGS", "")


def test_event_type_counts_use_five_minute_event_time_windows(
    spark: SparkSession,
) -> None:
    events = spark.createDataFrame(
        [
            ("PushEvent", "acme/one", _at("2026-08-29T12:01:00")),
            ("PushEvent", "acme/two", _at("2026-08-29T12:04:59")),
            ("IssueEvent", "acme/one", _at("2026-08-29T12:05:00")),
        ],
        EVENT_SCHEMA,
    )

    actual = event_type_counts(events).orderBy("window_start", "event_type")
    expected = spark.createDataFrame(
        [
            (_at("2026-08-29T12:00:00"), _at("2026-08-29T12:05:00"), "PushEvent", 2),
            (_at("2026-08-29T12:05:00"), _at("2026-08-29T12:10:00"), "IssueEvent", 1),
        ],
        StructType(
            [
                StructField("window_start", TimestampType(), False),
                StructField("window_end", TimestampType(), False),
                StructField("event_type", StringType(), False),
                StructField("count", LongType(), False),
            ]
        ),
    )
    assertDataFrameEqual(actual, expected, checkRowOrder=True)


def test_trending_repositories_are_top_n_per_window_with_stable_ties(
    spark: SparkSession,
) -> None:
    events = spark.createDataFrame(
        [
            ("PushEvent", "acme/beta", _at("2026-08-29T12:01:00")),
            ("IssueEvent", "acme/beta", _at("2026-08-29T12:02:00")),
            ("PushEvent", "acme/alpha", _at("2026-08-29T12:03:00")),
            ("PushEvent", "acme/gamma", _at("2026-08-29T12:04:00")),
            ("PushEvent", None, _at("2026-08-29T12:04:30")),
        ],
        EVENT_SCHEMA,
    )

    actual = trending_repositories(events, top_n=2).orderBy("window_start", "score", "repo")
    expected = spark.createDataFrame(
        [
            (_at("2026-08-29T12:00:00"), "acme/alpha", 1),
            (_at("2026-08-29T12:00:00"), "acme/beta", 2),
        ],
        StructType(
            [
                StructField("window_start", TimestampType(), False),
                StructField("repo", StringType(), False),
                StructField("score", LongType(), False),
            ]
        ),
    )
    assertDataFrameEqual(actual, expected, checkRowOrder=True)


def _at(value: str) -> datetime:
    return datetime.fromisoformat(value).replace(tzinfo=timezone.utc)
