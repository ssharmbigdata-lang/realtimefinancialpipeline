"""
test_replay.py

Hard requirement: Restart / replay safety.
If the process crashes mid-batch and restarts, it must resume without
double-applying or dropping events.
Replaying the entire input must produce identical aggregates.
"""
import asyncpg
import pytest

from src.ingestion.processor import ProcessResult, process_event
from src.schemas import TransactionEvent
from tests.conftest import make_event


async def _snapshot_aggregates(db_conn: asyncpg.Connection, account_id: str) -> dict:
    """Capture current aggregate state for an account."""
    balance = await db_conn.fetchval(
        "SELECT balance_paise FROM account_balances WHERE account_id = $1", account_id
    )
    positions = await db_conn.fetch(
        "SELECT instrument, net_position FROM account_positions WHERE account_id = $1 ORDER BY instrument",
        account_id,
    )
    rollups = await db_conn.fetch(
        "SELECT rollup_date, net_paise, event_count FROM daily_rollups WHERE account_id = $1 ORDER BY rollup_date",
        account_id,
    )
    return {
        "balance": balance,
        "positions": {r["instrument"]: r["net_position"] for r in positions},
        "rollups": {str(r["rollup_date"]): (r["net_paise"], r["event_count"]) for r in rollups},
    }


@pytest.mark.asyncio
async def test_full_replay_produces_identical_aggregates(db_conn):
    """
    Process a realistic batch of 20 events (mix of types, accounts, dates).
    Snapshot aggregates.
    Replay ALL events.
    Assert aggregates are byte-for-byte identical.
    """
    from datetime import datetime, timedelta, timezone
    acc = "ACC_REPLAY2"
    instr = "TCS"

    def dt(days_ago: int) -> datetime:
        return datetime.now(timezone.utc) - timedelta(days=days_ago)

    events = []
    for i in range(5):
        events.append(make_event(event_id=f"rep-credit-{i}", account_id=acc, amount_paise=10_000 * (i + 1), type="CREDIT", event_time=dt(i)))
    for i in range(5):
        events.append(make_event(event_id=f"rep-debit-{i}",  account_id=acc, amount_paise=2_000  * (i + 1), type="DEBIT",  event_time=dt(i)))
    for i in range(5):
        events.append(make_event(event_id=f"rep-buy-{i}",    account_id=acc, instrument=instr, amount_paise=5_000 * (i + 1), type="BUY",    event_time=dt(i)))
    for i in range(5):
        events.append(make_event(event_id=f"rep-sell-{i}",   account_id=acc, instrument=instr, amount_paise=1_000 * (i + 1), type="SELL",   event_time=dt(i)))

    # First pass
    for raw in events:
        await process_event(db_conn, TransactionEvent.model_validate(raw))

    snapshot_1 = await _snapshot_aggregates(db_conn, acc)

    # Full replay — every event must be a DUPLICATE
    for raw in events:
        outcome = await process_event(db_conn, TransactionEvent.model_validate(raw))
        assert outcome.result == ProcessResult.DUPLICATE, (
            f"Event {raw['event_id']} was re-applied during replay — not idempotent!"
        )

    snapshot_2 = await _snapshot_aggregates(db_conn, acc)

    assert snapshot_1 == snapshot_2, (
        f"Aggregates changed after replay!\nBefore: {snapshot_1}\nAfter: {snapshot_2}"
    )


@pytest.mark.asyncio
async def test_partial_replay_after_simulated_crash(db_conn):
    """
    Simulate a crash mid-batch: process first 5 of 10 events, then replay all 10.
    Final state must equal processing all 10 exactly once.
    """
    acc = "ACC_CRASH"
    all_events = [
        make_event(event_id=f"crash-{i}", account_id=acc, amount_paise=1_000, type="CREDIT")
        for i in range(10)
    ]

    # Process only first 5 (simulates crash before batch completes)
    for raw in all_events[:5]:
        await process_event(db_conn, TransactionEvent.model_validate(raw))

    # After restart, replay all 10 (first 5 are duplicates, last 5 are new)
    applied = 0
    duplicates = 0
    for raw in all_events:
        outcome = await process_event(db_conn, TransactionEvent.model_validate(raw))
        if outcome.result == ProcessResult.APPLIED:
            applied += 1
        else:
            duplicates += 1

    assert applied == 5, f"Expected 5 newly applied, got {applied}"
    assert duplicates == 5, f"Expected 5 duplicates, got {duplicates}"

    balance = await db_conn.fetchval(
        "SELECT balance_paise FROM account_balances WHERE account_id = $1", acc
    )
    # All 10 events × 1_000 paise = 10_000
    assert balance == 10_000, f"Expected 10_000, got {balance}"
