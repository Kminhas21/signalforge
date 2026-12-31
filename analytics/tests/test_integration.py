import json
from datetime import datetime
from pathlib import Path
from typing import List

import psycopg
import pytest
from kafka import KafkaProducer
from testcontainers.kafka import KafkaContainer
from testcontainers.postgres import PostgresContainer

from analytics.job import AnalyticsConfig, run


pytestmark = pytest.mark.integration


class InternalKafkaContainer(KafkaContainer):
    """Expose the broker over Docker's internal bridge for nested test execution."""

    def get_container_host_ip(self) -> str:
        container = self.get_wrapped_container()
        container.reload()
        networks = container.attrs["NetworkSettings"]["Networks"]
        return str(next(iter(networks.values()))["IPAddress"])

    def get_exposed_port(self, port: int) -> str:
        return str(port)


class InternalPostgresContainer(PostgresContainer):
    """Expose Postgres over Docker's internal bridge for nested test execution."""

    def get_container_host_ip(self) -> str:
        container = self.get_wrapped_container()
        container.reload()
        networks = container.attrs["NetworkSettings"]["Networks"]
        return str(next(iter(networks.values()))["IPAddress"])

    def get_exposed_port(self, port: int) -> str:
        return str(port)


def test_available_now_stream_upserts_fixture_analytics() -> None:
    fixture = Path(__file__).parent / "fixtures" / "events.jsonl"
    with InternalKafkaContainer("confluentinc/cp-kafka:7.6.1") as kafka:
        postgres = InternalPostgresContainer("postgres:16.4", driver="psycopg")
        postgres.start()
        try:
            _run_assertions(fixture, kafka, postgres)
        finally:
            postgres.stop()


def test_stateful_windows_combine_events_across_available_now_microbatches() -> None:
    fixture = Path(__file__).parent / "fixtures" / "events.jsonl"
    with InternalKafkaContainer("confluentinc/cp-kafka:7.6.1") as kafka:
        postgres = InternalPostgresContainer("postgres:16.4", driver="psycopg")
        postgres.start()
        try:
            config = _config(
                kafka,
                postgres,
                "/tmp/signalforge-split-batches-checkpoint",
                "analytics-split-batches",
            )
            _publish(kafka, fixture.read_text(encoding="utf-8").splitlines())
            run(config, available_now=True)
            _publish(
                kafka,
                [
                    json.dumps(
                        {
                            "id": "spark-5",
                            "source": "github",
                            "event_type": "IssuesEvent",
                            "repo": "acme/alpha",
                            "actor": "octocat",
                            "ingested_at": "2026-08-29T12:04:00Z",
                        }
                    ),
                    json.dumps(
                        {
                            "id": "spark-6",
                            "source": "github",
                            "event_type": "PushEvent",
                            "repo": "acme/delta",
                            "actor": "octocat",
                            "ingested_at": "2026-08-29T12:16:00Z",
                        }
                    ),
                ],
            )
            run(config, available_now=True)

            connection_url = postgres.get_connection_url().replace(
                "postgresql+psycopg", "postgresql"
            )
            with psycopg.connect(connection_url) as connection:
                counts = connection.execute(
                    """SELECT window_start, event_type, count FROM analytics_event_counts
                       ORDER BY window_start, event_type"""
                ).fetchall()
                trending = connection.execute(
                    """SELECT window_start, repo, score FROM analytics_trending
                       ORDER BY window_start, score DESC, repo"""
                ).fetchall()

            assert counts == [
                (_timestamp("2026-08-29T12:00:00+00:00"), "IssuesEvent", 2),
                (_timestamp("2026-08-29T12:00:00+00:00"), "PushEvent", 2),
                (_timestamp("2026-08-29T12:05:00+00:00"), "PushEvent", 1),
                (_timestamp("2026-08-29T12:15:00+00:00"), "PushEvent", 1),
            ]
            assert trending == [
                (_timestamp("2026-08-29T12:00:00+00:00"), "acme/alpha", 3),
                (_timestamp("2026-08-29T12:00:00+00:00"), "acme/beta", 1),
                (_timestamp("2026-08-29T12:05:00+00:00"), "acme/gamma", 1),
                (_timestamp("2026-08-29T12:15:00+00:00"), "acme/delta", 1),
            ]
        finally:
            postgres.stop()


def _run_assertions(fixture: Path, kafka: KafkaContainer, postgres: PostgresContainer) -> None:
    _publish(kafka, fixture.read_text(encoding="utf-8").splitlines())

    run(
        _config(
            kafka,
            postgres,
            "/tmp/signalforge-integration-checkpoint",
            "analytics-fixture",
        ),
        available_now=True,
    )

    connection_url = postgres.get_connection_url().replace("postgresql+psycopg", "postgresql")
    with psycopg.connect(connection_url) as connection:
        counts = connection.execute(
            """SELECT event_type, count FROM analytics_event_counts
               ORDER BY window_start, event_type"""
        ).fetchall()
        trending = connection.execute(
            "SELECT repo, score FROM analytics_trending ORDER BY window_start, score DESC, repo"
        ).fetchall()

    assert counts == [("IssuesEvent", 1), ("PushEvent", 2), ("PushEvent", 1)]
    assert trending == [("acme/alpha", 2), ("acme/beta", 1), ("acme/gamma", 1)]


def _jdbc_url(postgres: PostgresContainer) -> str:
    host = postgres.get_container_host_ip()
    return f"jdbc:postgresql://{host}:{postgres.get_exposed_port(5432)}/" f"{postgres.POSTGRES_DB}"


def _config(
    kafka: KafkaContainer, postgres: PostgresContainer, checkpoint: str, group_id: str
) -> AnalyticsConfig:
    return AnalyticsConfig(
        kafka_bootstrap_servers=kafka.get_bootstrap_server(),
        postgres_url=_jdbc_url(postgres),
        postgres_user=postgres.POSTGRES_USER,
        postgres_credential=postgres.POSTGRES_PASSWORD,
        checkpoint_location=checkpoint,
        top_n=2,
        group_id=group_id,
    )


def _publish(kafka: KafkaContainer, messages: List[str]) -> None:
    producer = KafkaProducer(bootstrap_servers=kafka.get_bootstrap_server())
    try:
        for line in messages:
            event = json.loads(line)
            producer.send("events.raw", key=event["repo"].encode(), value=line.encode()).get(
                timeout=10
            )
        producer.flush()
    finally:
        producer.close()


def _timestamp(value: str) -> object:
    return datetime.fromisoformat(value)
