"""
conftest.py — Testcontainers fixtures for Kafka + PostgreSQL.

No manual infrastructure required: running `pytest` from a clean clone
will spin up ephemeral Kafka and PostgreSQL containers automatically.

Fixtures:
  pg_dsn       — asyncpg-compatible DSN for the test PostgreSQL instance
  kafka_dsn    — bootstrap server string for the test Kafka instance
  db_conn      — fresh asyncpg connection per test (tables created, wiped between tests)
  kafka_producer — confluent-kafka Producer connected to the test Kafka
"""
from __future__ import annotations

import asyncio
import json
import uuid
from datetime import datetime, timezone

import asyncpg
import pytest
import pytest_asyncio
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from testcontainers.kafka import KafkaContainer
from testcontainers.postgres import PostgresContainer

from src.models import Base
from sqlalchemy.ext.asyncio import create_async_engine


# ── Containers (session-scoped: started once for the whole test run) ──────────

@pytest.fixture(scope="session")
def postgres_container():
    with PostgresContainer("postgres:16-alpine") as pg:
        yield pg


@pytest.fixture(scope="session")
def kafka_container():
    with KafkaContainer("confluentinc/cp-kafka:7.6.0") as kafka:
        yield kafka


@pytest.fixture(scope="session")
def pg_dsn(postgres_container) -> str:
    """asyncpg-compatible DSN for the test PostgreSQL instance."""
    url = postgres_container.get_connection_url()
    # Convert sqlalchemy URL → asyncpg DSN
    return url.replace("postgresql+psycopg2://", "postgresql://").replace(
        "postgresql://", "postgresql://"
    )


@pytest.fixture(scope="session")
def kafka_bootstrap(kafka_container) -> str:
    """Bootstrap server address for the test Kafka instance."""
    return kafka_container.get_bootstrap_server()


# ── Schema setup (session-scoped) ────────────────────────────────────────────

@pytest.fixture(scope="session")
def event_loop_policy():
    return asyncio.DefaultEventLoopPolicy()


@pytest_asyncio.fixture(scope="session")
async def _create_schema(pg_dsn):
    """Create all tables once for the session."""
    sa_url = pg_dsn.replace("postgresql://", "postgresql+asyncpg://")
    engine = create_async_engine(sa_url)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    await engine.dispose()


# ── Per-test DB connection (tables wiped between tests) ───────────────────────

@pytest_asyncio.fixture
async def db_conn(pg_dsn, _create_schema) -> asyncpg.Connection:
    """
    Yield a clean asyncpg connection.
    Truncates all tables before each test so tests are fully isolated.
    """
    conn = await asyncpg.connect(pg_dsn)
    # Wipe all data (preserve schema)
    await conn.execute(
        "TRUNCATE events, account_balances, account_positions, daily_rollups RESTART IDENTITY CASCADE"
    )
    yield conn
    await conn.close()


# ── Kafka producer ────────────────────────────────────────────────────────────

@pytest.fixture(scope="session")
def kafka_producer(kafka_bootstrap) -> Producer:
    """Confluent Kafka Producer connected to the test Kafka instance."""
    return Producer({"bootstrap.servers": kafka_bootstrap})


@pytest.fixture(scope="session")
def kafka_topic(kafka_bootstrap) -> str:
    """Create the test topic and return its name."""
    topic_name = "test-transactions"
    admin = AdminClient({"bootstrap.servers": kafka_bootstrap})
    admin.create_topics([NewTopic(topic_name, num_partitions=4, replication_factor=1)])
    return topic_name


# ── Helper factories ──────────────────────────────────────────────────────────

def make_event(
    *,
    event_id: str | None = None,
    account_id: str = "ACC001",
    instrument: str = "INFY",
    amount_paise: int = 100_00,   # ₹100 in paise
    type: str = "CREDIT",
    event_time: datetime | None = None,
    producer_seq: int = 1,
) -> dict:
    """Build a raw event dict for use in tests."""
    return {
        "event_id": event_id or str(uuid.uuid4()),
        "account_id": account_id,
        "instrument": instrument,
        "amount_paise": amount_paise,
        "type": type,
        "event_time": (event_time or datetime.now(timezone.utc)).isoformat(),
        "producer_seq": producer_seq,
    }
