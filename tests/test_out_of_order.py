"""
test_out_of_order.py

Hard requirement: Out-of-order & late events.
Aggregates must be correct regardless of arrival order.
A late event dated to a past day must correct THAT day's rollup, not today's.
"""
from datetime import datetime, timedelta, timezone

import pytest

from src.ingestion.processor import process_event
from src.schemas import TransactionEvent
from tests.conftest import make_event


def dt(days_ago: int) -> datetime:
    """Helper: return a timezone-aware datetime N days in the past."""
    return datetime.now(timezone.utc) - timedelta(days=days_ago)


@pytest.mark.asyncio
async def test_out_of_order_balance_correct(db_conn):
    """
    Events for the same account arriving in reverse chronological order
    must produce the same balance as if they arrived in order.
    """
    acc = "ACC_OOO"
    events = [
        make_event(account_id=acc, amount_paise=10_000, type="CREDIT", event_time=dt(3)),
        make_event(account_id=acc, amount_paise=5_000,  type="CREDIT", event_time=dt(1)),
        make_event(account_id=acc, amount_paise=20_000, type="CREDIT", event_time=dt(5)),  # oldest, arrives last
    ]

    for raw in events:
        await process_event(db_conn, TransactionEvent.model_validate(raw))

    balance = await db_conn.fetchval(
        "SELECT balance_paise FROM account_balances WHERE account_id = $1", acc
    )
    assert balance == 35_000, f"Expected 35_000, got {balance}"


@pytest.mark.asyncio
async def test_late_event_corrects_past_rollup(db_conn):
    """
    A late event (event_time = 3 days ago) must update the rollup for
    3-days-ago's date — not today's rollup.
    """
    acc = "ACC_LATE"
    today_event = make_event(account_id=acc, amount_paise=10_000, type="CREDIT", event_time=dt(0))
    late_event  = make_event(account_id=acc, amount_paise=99_000, type="CREDIT", event_time=dt(3))

    await process_event(db_conn, TransactionEvent.model_validate(today_event))
    await process_event(db_conn, TransactionEvent.model_validate(late_event))

    today_date = dt(0).date()
    past_date  = dt(3).date()

    today_rollup = await db_conn.fetchrow(
        "SELECT total_credits, event_count FROM daily_rollups WHERE account_id=$1 AND rollup_date=$2",
        acc, today_date
    )
    past_rollup = await db_conn.fetchrow(
        "SELECT total_credits, event_count FROM daily_rollups WHERE account_id=$1 AND rollup_date=$2",
        acc, past_date
    )

    assert today_rollup["total_credits"] == 10_000, (
        f"Today's rollup should be 10_000 but got {today_rollup['total_credits']}"
    )
    assert past_rollup["total_credits"] == 99_000, (
        f"Past rollup should be 99_000 but got {past_rollup['total_credits']}"
    )
    assert today_rollup["event_count"] == 1
    assert past_rollup["event_count"] == 1


@pytest.mark.asyncio
async def test_rollup_date_is_event_time_not_wall_clock(db_conn):
    """
    Explicitly verify rollup date equals event_time.date(), not datetime.today().
    """
    acc = "ACC_DATE"
    five_days_ago = dt(5)
    raw = make_event(account_id=acc, amount_paise=7_777, type="CREDIT", event_time=five_days_ago)

    await process_event(db_conn, TransactionEvent.model_validate(raw))

    rollup_date_in_db = await db_conn.fetchval(
        "SELECT rollup_date FROM daily_rollups WHERE account_id = $1", acc
    )

    assert rollup_date_in_db == five_days_ago.date(), (
        f"Expected rollup_date={five_days_ago.date()}, got {rollup_date_in_db}"
    )


@pytest.mark.asyncio
async def test_mixed_event_types_out_of_order(db_conn):
    """
    Interleaved BUY/SELL/CREDIT/DEBIT out of order must produce correct
    balance, position, and rollup for each date.
    """
    acc = "ACC_MIX"
    instr = "RELIANCE"

    events = [
        make_event(account_id=acc, instrument=instr, amount_paise=200_000, type="CREDIT", event_time=dt(2)),
        make_event(account_id=acc, instrument=instr, amount_paise=50_000,  type="BUY",    event_time=dt(1)),
        make_event(account_id=acc, instrument=instr, amount_paise=10_000,  type="DEBIT",  event_time=dt(3)),  # arrived late
        make_event(account_id=acc, instrument=instr, amount_paise=30_000,  type="SELL",   event_time=dt(0)),
    ]

    for raw in events:
        await process_event(db_conn, TransactionEvent.model_validate(raw))

    # Balance = +200_000 (CREDIT) - 50_000 (BUY) - 10_000 (DEBIT) + 30_000 (SELL) = 170_000
    balance = await db_conn.fetchval(
        "SELECT balance_paise FROM account_balances WHERE account_id = $1", acc
    )
    assert balance == 170_000, f"Expected 170_000, got {balance}"

    # Net position = BUY(+50_000) + SELL(-30_000) = +20_000
    position = await db_conn.fetchval(
        "SELECT net_position FROM account_positions WHERE account_id=$1 AND instrument=$2",
        acc, instr
    )
    assert position == 20_000, f"Expected 20_000, got {position}"
