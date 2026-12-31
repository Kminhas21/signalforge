"""SignalForge PySpark Structured Streaming analytics job."""

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, List, cast

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming.listener import (
    QueryProgressEvent,
    QueryStartedEvent,
    QueryTerminatedEvent,
    StreamingQueryListener,
)
from pyspark.sql.types import StringType, StructField, StructType

from analytics.transforms import WATERMARK_DELAY, stateful_metrics
from analytics.telemetry import configure_tracing

SPARK_VERSION = "3.5.3"
SCALA_VERSION = "2.12"
KAFKA_CONNECTOR = f"org.apache.spark:spark-sql-kafka-0-10_{SCALA_VERSION}:{SPARK_VERSION}"
POSTGRES_CONNECTOR = "org.postgresql:postgresql:42.7.4"

EVENT_SCHEMA = StructType(
    [
        StructField("id", StringType(), False),
        StructField("source", StringType(), False),
        StructField("event_type", StringType(), False),
        StructField("repo", StringType(), True),
        StructField("actor", StringType(), True),
        StructField("ingested_at", StringType(), False),
    ]
)


@dataclass(frozen=True)
class AnalyticsConfig:
    kafka_bootstrap_servers: str
    postgres_url: str
    postgres_user: str
    postgres_credential: str
    checkpoint_location: str
    top_n: int = 10
    topic: str = "events.raw"
    group_id: str = "analytics"

    @classmethod
    def from_env(cls) -> "AnalyticsConfig":
        return cls(
            kafka_bootstrap_servers=os.getenv("SIGNALFORGE_KAFKA_BROKERS", "localhost:29092"),
            postgres_url=_required("SIGNALFORGE_POSTGRES_JDBC_URL"),
            postgres_user=_required("SIGNALFORGE_POSTGRES_USER"),
            postgres_credential=_required("SIGNALFORGE_POSTGRES_PASSWORD"),
            checkpoint_location=os.getenv(
                "SIGNALFORGE_SPARK_CHECKPOINT", "/tmp/signalforge-analytics"
            ),
            top_n=int(os.getenv("SIGNALFORGE_ANALYTICS_TOP_N", "10")),
            topic=os.getenv("SIGNALFORGE_KAFKA_TOPIC", "events.raw"),
            group_id=os.getenv("SIGNALFORGE_KAFKA_GROUP", "analytics"),
        )

    @property
    def readiness_marker(self) -> str:
        return str(Path(self.checkpoint_location) / ".ready")


class QueryProgressReadiness(StreamingQueryListener):
    """Expose readiness only after Spark has completed a Kafka microbatch."""

    def __init__(self, marker: str) -> None:
        self.marker = Path(marker)

    def onQueryStarted(self, event: QueryStartedEvent) -> None:
        del event

    def onQueryProgress(self, event: QueryProgressEvent) -> None:
        del event
        self.marker.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.marker.with_suffix(".tmp")
        temporary.write_text("ready\n", encoding="utf-8")
        temporary.replace(self.marker)

    def onQueryTerminated(self, event: QueryTerminatedEvent) -> None:
        del event
        self.marker.unlink(missing_ok=True)


def parse_events(kafka_rows: DataFrame) -> DataFrame:
    parsed = kafka_rows.select(
        F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("event")
    ).select("event.*")
    return (
        parsed.withColumn("event_time", F.to_timestamp("ingested_at"))
        .where(F.col("event_time").isNotNull() & F.col("event_type").isNotNull())
        .withWatermark("event_time", WATERMARK_DELAY)
    )


def write_analytics_batch(metrics: DataFrame, _: int, config: AnalyticsConfig) -> None:
    """Upsert stateful streaming metrics and materialize affected window top-N."""
    jvm = _jvm(metrics)
    loader = jvm.java.lang.Thread.currentThread().getContextClassLoader()
    driver = loader.loadClass("org.postgresql.Driver").newInstance()
    properties = jvm.java.util.Properties()
    properties.setProperty("user", config.postgres_user)
    properties.setProperty("password", config.postgres_credential)
    connection = driver.connect(config.postgres_url, properties)
    try:
        connection.setAutoCommit(False)
        _execute(
            connection,
            """CREATE TABLE IF NOT EXISTS analytics_event_counts (
                 window_start TIMESTAMPTZ NOT NULL, window_end TIMESTAMPTZ NOT NULL,
                 event_type TEXT NOT NULL, count BIGINT NOT NULL,
                 PRIMARY KEY (window_start, event_type))""",
        )
        _execute(
            connection,
            """CREATE TABLE IF NOT EXISTS analytics_trending (
                 window_start TIMESTAMPTZ NOT NULL, repo TEXT NOT NULL, score BIGINT NOT NULL,
                 PRIMARY KEY (window_start, repo))""",
        )
        _execute(
            connection,
            """CREATE TABLE IF NOT EXISTS analytics_repo_scores (
                 window_start TIMESTAMPTZ NOT NULL, window_end TIMESTAMPTZ NOT NULL,
                 repo TEXT NOT NULL, score BIGINT NOT NULL,
                 PRIMARY KEY (window_start, repo))""",
        )
        changed_windows = _upsert_metrics(connection, metrics)
        for window_start in changed_windows:
            _refresh_trending(connection, metrics, window_start, config.top_n)
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


def run(config: AnalyticsConfig, available_now: bool = False) -> None:
    tracer, shutdown = configure_tracing(
        os.getenv("SIGNALFORGE_OTEL_ENABLED", "false").lower() == "true",
        "signalforge-analytics",
    )
    try:
        with tracer.start_as_current_span("spark.job"):
            readiness = QueryProgressReadiness(config.readiness_marker)
            Path(config.readiness_marker).unlink(missing_ok=True)
            spark = (
                SparkSession.builder.appName("signalforge-analytics")
                .config("spark.sql.session.timeZone", "UTC")
                .getOrCreate()
            )
            spark.streams.addListener(readiness)
            source = (
                spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", config.kafka_bootstrap_servers)
                .option("subscribe", config.topic)
                .option("startingOffsets", "earliest")
                .option("kafka.group.id", config.group_id)
                .load()
            )
            writer = (
                stateful_metrics(parse_events(source))
                .writeStream.foreachBatch(
                    lambda frame, batch_id: write_analytics_batch(frame, batch_id, config)
                )
                .option("checkpointLocation", config.checkpoint_location)
                .outputMode("update")
            )
            try:
                query = (
                    writer.trigger(availableNow=True).start() if available_now else writer.start()
                )
                query.awaitTermination()
            finally:
                spark.streams.removeListener(readiness)
    finally:
        shutdown()


def _upsert_metrics(connection: object, metrics: DataFrame) -> List[object]:
    counts = connection.prepareStatement(  # type: ignore[attr-defined]
        """INSERT INTO analytics_event_counts(window_start, window_end, event_type, count)
           VALUES (?, ?, ?, ?) ON CONFLICT(window_start, event_type) DO UPDATE SET
           window_end=EXCLUDED.window_end, count=EXCLUDED.count"""
    )
    scores = connection.prepareStatement(  # type: ignore[attr-defined]
        """INSERT INTO analytics_repo_scores(window_start, window_end, repo, score)
           VALUES (?, ?, ?, ?) ON CONFLICT(window_start, repo) DO UPDATE SET
           window_end=EXCLUDED.window_end, score=EXCLUDED.score"""
    )
    changed_windows = []
    try:
        for row in metrics.toLocalIterator():
            target = counts if row.metric_kind == "event_type_count" else scores
            target.setTimestamp(1, _timestamp(metrics, row.window_start))
            target.setTimestamp(2, _timestamp(metrics, row.window_end))
            target.setString(3, row.metric_key)
            target.setLong(4, row.value)
            target.addBatch()
            if row.metric_kind == "repository_score":
                changed_windows.append(row.window_start)
        counts.executeBatch()
        scores.executeBatch()
    finally:
        counts.close()
        scores.close()
    return list(dict.fromkeys(changed_windows))


def _refresh_trending(
    connection: object, frame: DataFrame, window_start: object, top_n: int
) -> None:
    delete = connection.prepareStatement(  # type: ignore[attr-defined]
        "DELETE FROM analytics_trending WHERE window_start = ?"
    )
    insert = connection.prepareStatement(  # type: ignore[attr-defined]
        """INSERT INTO analytics_trending(window_start, repo, score)
           SELECT window_start, repo, score FROM (
             SELECT window_start, repo, score,
                    ROW_NUMBER() OVER (ORDER BY score DESC, repo ASC) AS rank
             FROM analytics_repo_scores WHERE window_start = ?
           ) ranked WHERE rank <= ?"""
    )
    try:
        timestamp = _timestamp(frame, window_start)
        delete.setTimestamp(1, timestamp)
        delete.executeUpdate()
        insert.setTimestamp(1, timestamp)
        insert.setInt(2, top_n)
        insert.executeUpdate()
    finally:
        delete.close()
        insert.close()


def _timestamp(frame: DataFrame, value: object) -> object:
    return _jvm(frame).java.sql.Timestamp.valueOf(
        value.strftime("%Y-%m-%d %H:%M:%S")  # type: ignore[attr-defined]
    )


def _execute(connection: object, sql: str) -> None:
    statement = connection.createStatement()  # type: ignore[attr-defined]
    try:
        statement.execute(sql)
    finally:
        statement.close()


def _required(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise ValueError(f"{name} is required")
    return value


def _jvm(frame: DataFrame) -> Any:
    return cast(Any, frame.sparkSession._jvm)


if __name__ == "__main__":
    run(AnalyticsConfig.from_env())
