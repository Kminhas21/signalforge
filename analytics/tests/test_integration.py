import json
from pathlib import Path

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


def _run_assertions(fixture: Path, kafka: KafkaContainer, postgres: PostgresContainer) -> None:
    producer = KafkaProducer(bootstrap_servers=kafka.get_bootstrap_server())
    for line in fixture.read_text(encoding="utf-8").splitlines():
        event = json.loads(line)
        producer.send("events.raw", key=event["repo"].encode(), value=line.encode()).get(timeout=10)
    producer.flush()
    producer.close()

    run(
        AnalyticsConfig(
            kafka_bootstrap_servers=kafka.get_bootstrap_server(),
            postgres_url=_jdbc_url(postgres),
            postgres_user=postgres.POSTGRES_USER,
            postgres_credential=postgres.POSTGRES_PASSWORD,
            checkpoint_location="/tmp/signalforge-integration-checkpoint",
            top_n=2,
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
