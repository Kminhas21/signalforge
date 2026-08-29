"""SignalForge PySpark Structured Streaming analytics job."""

import os
from dataclasses import dataclass
from typing import Any, cast

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from analytics.transforms import WATERMARK_DELAY, event_type_counts, trending_repositories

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
        )


def parse_events(kafka_rows: DataFrame) -> DataFrame:
    parsed = kafka_rows.select(
        F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("event")
    ).select("event.*")
    return (
        parsed.withColumn("event_time", F.to_timestamp("ingested_at"))
        .where(F.col("event_time").isNotNull() & F.col("event_type").isNotNull())
        .withWatermark("event_time", WATERMARK_DELAY)
    )


def write_analytics_batch(batch: DataFrame, _: int, config: AnalyticsConfig) -> None:
    """JDBC upsert seam invoked by Structured Streaming foreachBatch."""
    counts = event_type_counts(batch)
    trending = trending_repositories(batch, config.top_n)
    jvm = _jvm(batch)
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
        _upsert_counts(connection, counts)
        _upsert_trending(connection, trending)
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


def run(config: AnalyticsConfig, available_now: bool = False) -> None:
    spark = (
        SparkSession.builder.appName("signalforge-analytics")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    source = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.kafka_bootstrap_servers)
        .option("subscribe", config.topic)
        .option("startingOffsets", "earliest")
        .option("kafka.group.id", config.group_id)
        .load()
    )
    writer = (
        parse_events(source)
        .writeStream.foreachBatch(
            lambda frame, batch_id: write_analytics_batch(frame, batch_id, config)
        )
        .option("checkpointLocation", config.checkpoint_location)
    )
    query = writer.trigger(availableNow=True).start() if available_now else writer.start()
    query.awaitTermination()


def _upsert_counts(connection: object, rows: DataFrame) -> None:
    statement = connection.prepareStatement(  # type: ignore[attr-defined]
        """INSERT INTO analytics_event_counts(window_start, window_end, event_type, count)
           VALUES (?, ?, ?, ?) ON CONFLICT(window_start, event_type) DO UPDATE SET
           window_end=EXCLUDED.window_end, count=EXCLUDED.count"""
    )
    try:
        for row in rows.toLocalIterator():
            statement.setTimestamp(1, _timestamp(rows, row.window_start))
            statement.setTimestamp(2, _timestamp(rows, row.window_end))
            statement.setString(3, row.event_type)
            statement.setLong(4, row["count"])
            statement.addBatch()
        statement.executeBatch()
    finally:
        statement.close()


def _upsert_trending(connection: object, rows: DataFrame) -> None:
    statement = connection.prepareStatement(  # type: ignore[attr-defined]
        """INSERT INTO analytics_trending(window_start, repo, score) VALUES (?, ?, ?)
           ON CONFLICT(window_start, repo) DO UPDATE SET score=EXCLUDED.score"""
    )
    try:
        for row in rows.toLocalIterator():
            statement.setTimestamp(1, _timestamp(rows, row.window_start))
            statement.setString(2, row.repo)
            statement.setLong(3, row.score)
            statement.addBatch()
        statement.executeBatch()
    finally:
        statement.close()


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
