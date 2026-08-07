"""
Core idempotent event processor.

Every event is applied inside a single PostgreSQL transaction:

  BEGIN
    INSERT INTO events (event_id, ...) ON CONFLICT (event_id) DO NOTHING
    → if 0 rows inserted: event already seen → return ProcessResult.DUPLICATE (no-op)
    → if 1 row inserted:
        INSERT INTO account_balances ... ON CONFLICT DO UPDATE balance += delta
        INSERT INTO account_positions ... ON CONFLICT DO UPDATE position += delta   (BUY/SELL only)
        INSERT INTO daily_rollups ... ON CONFLICT DO UPDATE                          (keyed by event_time DATE)
  COMMIT

Guarantees:
  - Exactly-once effect: duplicate event_id is a no-op
  - Out-of-order / late events: rollup keyed by event_time date, not arrival time
  - Concurrency safe: UPDATE balance = balance + delta is atomic; no app-level R-M-W
  - Replay safe: replaying the full event log produces identical aggregates
"""
from __future__ import annotations

import asyncio
import enum
import logging
from dataclasses import dataclass

import asyncpg

from src.aggregates.updater import compute_delta
from src.schemas import TransactionEvent

logger = logging.getLogger(__name__)


class ProcessResult(enum.Enum):
    APPLIED = "applied"
    DUPLICATE = "duplicate"


@dataclass(frozen=True)
class ProcessOutcome:
    result: ProcessResult
    event_id: str


async def process_event(
    conn: asyncpg.Connection,
    event: TransactionEvent,
) -> ProcessOutcome:
    """
    Apply a single TransactionEvent to all aggregate tables within one transaction.

    Args:
        conn: A raw asyncpg connection (caller manages lifecycle).
        event: Validated TransactionEvent instance.

    Returns:
        ProcessOutcome indicating whether the event was APPLIED or skipped as a DUPLICATE.
    """
    delta = compute_delta(event.type, event.amount_paise)
    rollup_date = event.event_time.date()

    async with conn.transaction():
        # ── Step 1: Idempotency guard ──────────────────────────────────────────
        # Insert into events; if event_id already exists, DO NOTHING and return 0.
        inserted = await conn.fetchval(
            """
            INSERT INTO events (event_id, account_id, instrument, amount_paise, type,
                                event_time, producer_seq)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            ON CONFLICT (event_id) DO NOTHING
            RETURNING 1
            """,
            event.event_id,
            event.account_id,
            event.instrument,
            event.amount_paise,
            event.type,
            event.event_time,
            event.producer_seq,
        )

        if inserted is None:
            # event_id already processed — skip all aggregate updates
            logger.debug("Duplicate event skipped: %s", event.event_id)
            return ProcessOutcome(result=ProcessResult.DUPLICATE, event_id=event.event_id)

        # ── Step 2: Update running balance ────────────────────────────────────
        await conn.execute(
            """
            INSERT INTO account_balances (account_id, balance_paise)
            VALUES ($1, $2)
            ON CONFLICT (account_id) DO UPDATE
                SET balance_paise = account_balances.balance_paise + EXCLUDED.balance_paise,
                    updated_at    = now()
            """,
            event.account_id,
            delta.balance_delta,
        )

        # ── Step 3: Update net position (BUY / SELL only) ────────────────────
        if delta.position_delta != 0:
            await conn.execute(
                """
                INSERT INTO account_positions (account_id, instrument, net_position)
                VALUES ($1, $2, $3)
                ON CONFLICT (account_id, instrument) DO UPDATE
                    SET net_position = account_positions.net_position + EXCLUDED.net_position,
                        updated_at   = now()
                """,
                event.account_id,
                event.instrument,
                delta.position_delta,
            )

        # ── Step 4: Update daily rollup (keyed by event_time DATE, not now()) ─
        is_credit = event.type in ("CREDIT", "SELL")
        credit_amount = event.amount_paise if is_credit else 0
        debit_amount  = event.amount_paise if not is_credit else 0

        await conn.execute(
            """
            INSERT INTO daily_rollups (account_id, rollup_date,
                                       total_credits, total_debits, net_paise, event_count)
            VALUES ($1, $2, $3, $4, $5, 1)
            ON CONFLICT (account_id, rollup_date) DO UPDATE
                SET total_credits = daily_rollups.total_credits + EXCLUDED.total_credits,
                    total_debits  = daily_rollups.total_debits  + EXCLUDED.total_debits,
                    net_paise     = daily_rollups.net_paise     + $6,
                    event_count   = daily_rollups.event_count   + 1
            """,
            event.account_id,
            rollup_date,
            credit_amount,
            debit_amount,
            delta.balance_delta,   # net_paise initial insert value
            delta.balance_delta,   # net_paise increment on conflict
        )

    logger.debug("Applied event %s for account %s", event.event_id, event.account_id)
    return ProcessOutcome(result=ProcessResult.APPLIED, event_id=event.event_id)
