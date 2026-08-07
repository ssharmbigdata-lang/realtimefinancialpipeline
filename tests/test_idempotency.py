"""
test_idempotency.py

Hard requirement: Exactly-once effect.
A duplicated event must not double-count.
Reprocessing the entire input must produce identical aggregates.
"""
import pytest

from src.ingestion.processor import ProcessResult, process_event
from src.schemas import TransactionEvent
from tests.conftest import make_event


@pytest.mark.asyncio
async def test_single_event_applied(db_conn):
    """A new event is applied and balance is updated."""
    raw = make_event(amount_paise=10_000, type="CREDIT", account_id="ACC1")
    event = TransactionEvent.model_validate(raw)

    outcome = await process_event(db_conn, event)
    assert outcome.result == ProcessResult.APPLIED

    row = await db_conn.fetchrow(
        "SELECT balance_paise FROM account_balances WHERE account_id = $1", "ACC1"
    )
    assert row["balance_paise"] == 10_000


@pytest.mark.asyncio
async def test_duplicate_event_skipped(db_conn):
    """
    Sending the same event_id 3 times must result in balance updated only once.
    The second and third calls must return DUPLICATE.
    """
    raw = make_event(amount_paise=50_000, type="CREDIT", account_id="ACC2")
    event = TransactionEvent.model_validate(raw)

    # First ingestion
    r1 = await process_event(db_conn, event)
    assert r1.result == ProcessResult.APPLIED

    # Second ingestion — same event_id
    r2 = await process_event(db_conn, event)
    assert r2.result == ProcessResult.DUPLICATE

    # Third ingestion — still same event_id
    r3 = await process_event(db_conn, event)
    assert r3.result == ProcessResult.DUPLICATE

    # Balance must equal exactly ONE application of the event
    row = await db_conn.fetchrow(
        "SELECT balance_paise FROM account_balances WHERE account_id = $1", "ACC2"
    )
    assert row["balance_paise"] == 50_000, (
        f"Expected 50_000 paise but got {row['balance_paise']} — event was double-counted!"
    )


@pytest.mark.asyncio
async def test_full_replay_idempotent(db_conn):
    """
    Replaying the full event log must produce identical aggregates.
    Process 5 distinct events, record aggregates, replay all 5, assert unchanged.
    """
    from tests.conftest import make_event
    import uuid

    account_id = "ACC_REPLAY"
    events = [
        make_event(event_id=f"replay-{i}", account_id=account_id, amount_paise=1_000 * (i + 1), type="CREDIT")
        for i in range(5)
    ]

    # First pass
    for raw in events:
        await process_event(db_conn, TransactionEvent.model_validate(raw))

    balance_after_first = await db_conn.fetchval(
        "SELECT balance_paise FROM account_balances WHERE account_id = $1", account_id
    )

    # Second pass (full replay)
    for raw in events:
        outcome = await process_event(db_conn, TransactionEvent.model_validate(raw))
        assert outcome.result == ProcessResult.DUPLICATE, (
            f"Event {raw['event_id']} was re-applied during replay!"
        )

    balance_after_replay = await db_conn.fetchval(
        "SELECT balance_paise FROM account_balances WHERE account_id = $1", account_id
    )

    assert balance_after_first == balance_after_replay, (
        f"Replay changed balance: {balance_after_first} → {balance_after_replay}"
    )


@pytest.mark.asyncio
async def test_debit_reduces_balance(db_conn):
    """DEBIT should subtract from balance; combined with CREDIT it nets correctly."""
    acc = "ACC_DEBIT"

    credit = make_event(account_id=acc, amount_paise=100_000, type="CREDIT")
    debit  = make_event(account_id=acc, amount_paise=30_000,  type="DEBIT")

    await process_event(db_conn, TransactionEvent.model_validate(credit))
    await process_event(db_conn, TransactionEvent.model_validate(debit))

    balance = await db_conn.fetchval(
        "SELECT balance_paise FROM account_balances WHERE account_id = $1", acc
    )
    assert balance == 70_000
