"""
Kafka consumer — parallel workers that ingest transaction events.

Design:
  - N worker threads each own a Kafka consumer in the same consumer group.
  - Kafka partitions by account_id hash → all events for one account
    go to the same partition → consumed by one worker → no cross-worker
    contention on the same account's rows.
  - Offset is committed AFTER the DB transaction commits:
      crash after DB write but before commit  → event re-delivered, idempotency guard skips it ✓
      crash before DB write                   → event re-delivered, processed normally ✓
  - Micro-batching: poll up to MAX_BATCH_SIZE messages, process them in
    sequence, then commit offsets once — reduces Kafka round-trips.
"""
from __future__ import annotations

import asyncio
import json
import logging
import signal
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Optional

import asyncpg
from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from src.config import settings
from src.ingestion.processor import ProcessResult, process_event
from src.schemas import TransactionEvent

logger = logging.getLogger(__name__)

MAX_BATCH_SIZE = 100          # events to pull per poll
POLL_TIMEOUT_S = 1.0          # seconds to wait for messages if queue is empty
_shutdown_event = threading.Event()


def _make_consumer(worker_id: int) -> Consumer:
    """Create a confluent-kafka Consumer configured for this worker."""
    return Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": settings.kafka_consumer_group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,          # we commit manually, after DB write
            "session.timeout.ms": 30_000,
            "heartbeat.interval.ms": 10_000,
            "max.poll.interval.ms": 300_000,
            "client.id": f"pipeline-worker-{worker_id}",
        }
    )


async def _process_batch(
    conn: asyncpg.Connection,
    messages: list[dict],
) -> tuple[int, int]:
    """
    Process a batch of raw message dicts against the DB.
    Returns (applied_count, duplicate_count).
    """
    applied = 0
    duplicates = 0
    for raw in messages:
        try:
            event = TransactionEvent.model_validate(raw)
            outcome = await process_event(conn, event)
            if outcome.result == ProcessResult.APPLIED:
                applied += 1
            else:
                duplicates += 1
        except Exception as exc:
            # Log and skip malformed / schema-invalid messages — do not crash the worker
            logger.error("Failed to process message %s: %s", raw.get("event_id"), exc)
    return applied, duplicates


def _worker_thread(worker_id: int, db_dsn: str) -> None:
    """
    Synchronous entry point for each worker thread.
    Each worker runs its own asyncio event loop and asyncpg connection.
    """
    asyncio.run(_worker_async(worker_id, db_dsn))


async def _worker_async(worker_id: int, db_dsn: str) -> None:
    consumer = _make_consumer(worker_id)
    consumer.subscribe([settings.kafka_topic])
    logger.info("Worker %d started, subscribed to topic '%s'", worker_id, settings.kafka_topic)

    # Each worker owns its own DB connection (no pool contention between workers)
    conn = await asyncpg.connect(db_dsn)
    try:
        while not _shutdown_event.is_set():
            # ── Poll a micro-batch ──────────────────────────────────────────────
            messages: list[dict] = []
            raw_msgs = []

            for _ in range(MAX_BATCH_SIZE):
                msg = consumer.poll(timeout=POLL_TIMEOUT_S if not messages else 0)
                if msg is None:
                    break
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        break
                    raise KafkaException(msg.error())
                try:
                    messages.append(json.loads(msg.value().decode("utf-8")))
                    raw_msgs.append(msg)
                except json.JSONDecodeError as exc:
                    logger.error("Worker %d: JSON decode error: %s", worker_id, exc)

            if not messages:
                continue

            # ── Process batch ───────────────────────────────────────────────────
            applied, duplicates = await _process_batch(conn, messages)

            # ── Commit Kafka offsets AFTER DB has committed ─────────────────────
            # This is the replay-safety guarantee: if we crash here,
            # Kafka re-delivers; idempotency guard in DB prevents double-count.
            consumer.commit(asynchronous=False)

            logger.info(
                "Worker %d: batch of %d — applied=%d, duplicates=%d",
                worker_id,
                len(messages),
                applied,
                duplicates,
            )
    finally:
        await conn.close()
        consumer.close()
        logger.info("Worker %d shut down cleanly.", worker_id)


def run_consumers(db_dsn: str, num_workers: Optional[int] = None) -> None:
    """
    Launch N worker threads, each running their own Kafka consumer.
    Blocks until SIGINT/SIGTERM.
    """
    n = num_workers or settings.kafka_num_workers

    def _handle_signal(signum, frame):
        logger.info("Shutdown signal received — stopping workers…")
        _shutdown_event.set()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    logger.info("Starting %d Kafka consumer workers…", n)
    with ThreadPoolExecutor(max_workers=n, thread_name_prefix="kafka-worker") as pool:
        futures = [pool.submit(_worker_thread, i, db_dsn) for i in range(n)]
        for f in futures:
            f.result()   # re-raise any worker exceptions
    logger.info("All workers stopped.")
