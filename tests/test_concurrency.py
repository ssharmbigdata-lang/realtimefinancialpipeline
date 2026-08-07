"""
test_concurrency.py

Hard requirement: Concurrent ingestion.
Multiple workers processing events for the same account in parallel
must not lose updates or corrupt aggregates.
"""
import asyncio
import uuid

import asyncpg
import pytest

from src.ingestion.processor import process_event
from src.schemas import TransactionEvent
from tests.conftest import make_event


async def _worker(pg_dsn: str, events: list[dict]) -> None:
    """Simulate a consumer worker: own connection, process events sequentially."""
    conn = await asyncpg.connect(pg_dsn)
    try:
        for raw in events:
            await process_event(conn, TransactionEvent.model_validate(raw))
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_concurrent_workers_no_lost_updates(pg_dsn, _create_schema, db_conn):
    """
    50 concurrent asyncio tasks each send 20 CREDIT events for the same account.
    Total expected balance = 50 × 20 × 1_000 = 1_000_000 paise.
    No updates must be lost or double-counted.
    """
    acc = "ACC_CONCURRENT"
    num_workers = 50
    events_per_worker = 20
    amount_per_event = 1_000  # paise

    # Pre-wipe this account (db_conn already wiped all tables)
    # Build distinct event sets for each worker (no duplicate event_ids across workers)
    worker_events = [
        [
            make_event(
                event_id=f"conc-{w}-{e}",
                account_id=acc,
                amount_paise=amount_per_event,
                type="CREDIT",
            )
            for e in range(events_per_worker)
        ]
        for w in range(num_workers)
    ]

    # Run all workers concurrently
    await asyncio.gather(*[_worker(pg_dsn, evts) for evts in worker_events])

    expected = num_workers * events_per_worker * amount_per_event
    balance = await db_conn.fetchval(
        "SELECT balance_paise FROM account_balances WHERE account_id = $1", acc
    )
    assert balance == expected, (
        f"Concurrent update lost data: expected {expected} paise, got {balance}"
    )


@pytest.mark.asyncio
async def test_concurrent_duplicate_events_no_double_count(pg_dsn, _create_schema, db_conn):
    """
    50 concurrent workers all try to process the SAME event_id.
    Only one must succeed; balance must equal exactly one event's amount.
    """
    acc = "ACC_CONC_DUP"
    shared_event = make_event(
        event_id="shared-event-xyz",
        account_id=acc,
        amount_paise=99_000,
        type="CREDIT",
    )

    # All 50 workers attempt the same event
    await asyncio.gather(*[_worker(pg_dsn, [shared_event]) for _ in range(50)])

    balance = await db_conn.fetchval(
        "SELECT balance_paise FROM account_balances WHERE account_id = $1", acc
    )
    assert balance == 99_000, (
        f"Duplicate concurrent events double-counted: expected 99_000, got {balance}"
    )


@pytest.mark.asyncio
async def test_concurrent_mixed_event_types(pg_dsn, _create_schema, db_conn):
    """
    Multiple workers interleave CREDIT and DEBIT events for the same account.
    Final balance must be exactly (total_credits - total_debits).
    """
    acc = "ACC_MIXED_CONC"

    credit_events = [
        make_event(event_id=f"credit-{i}", account_id=acc, amount_paise=5_000, type="CREDIT")
        for i in range(30)
    ]
    debit_events = [
        make_event(event_id=f"debit-{i}", account_id=acc, amount_paise=2_000, type="DEBIT")
        for i in range(20)
    ]

    all_tasks = (
        [_worker(pg_dsn, [e]) for e in credit_events]
        + [_worker(pg_dsn, [e]) for e in debit_events]
    )
    await asyncio.gather(*all_tasks)

    expected = (30 * 5_000) - (20 * 2_000)   # 150_000 - 40_000 = 110_000
    balance = await db_conn.fetchval(
        "SELECT balance_paise FROM account_balances WHERE account_id = $1", acc
    )
    assert balance == expected, f"Expected {expected}, got {balance}"
