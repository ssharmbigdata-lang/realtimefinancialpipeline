"""
Query API routes — read account aggregates and daily rollups.
"""
from datetime import date

from fastapi import APIRouter, HTTPException, Query, status
from pydantic import BaseModel

from src.database import get_session

router = APIRouter(prefix="/accounts", tags=["query"])


# ── Response schemas ──────────────────────────────────────────────────────────

class PositionOut(BaseModel):
    instrument: str
    net_position: int  # paise


class AggregatesOut(BaseModel):
    account_id: str
    balance_paise: int
    positions: list[PositionOut]


class RollupOut(BaseModel):
    account_id: str
    rollup_date: date
    total_credits: int
    total_debits: int
    net_paise: int
    event_count: int


# ── Endpoints ─────────────────────────────────────────────────────────────────

@router.get(
    "/{account_id}/aggregates",
    response_model=AggregatesOut,
    summary="Get current balance and all instrument positions for an account",
)
async def get_aggregates(account_id: str) -> AggregatesOut:
    async with get_session() as session:
        from sqlalchemy import select, text

        # Running balance
        balance_row = await session.execute(
            text("SELECT balance_paise FROM account_balances WHERE account_id = :aid"),
            {"aid": account_id},
        )
        balance_row = balance_row.fetchone()
        if balance_row is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Account '{account_id}' not found.",
            )

        # All positions
        pos_rows = await session.execute(
            text(
                "SELECT instrument, net_position FROM account_positions "
                "WHERE account_id = :aid ORDER BY instrument"
            ),
            {"aid": account_id},
        )
        positions = [
            PositionOut(instrument=r.instrument, net_position=r.net_position)
            for r in pos_rows.fetchall()
        ]

        return AggregatesOut(
            account_id=account_id,
            balance_paise=balance_row.balance_paise,
            positions=positions,
        )


@router.get(
    "/{account_id}/rollup",
    response_model=RollupOut,
    summary="Get the daily rollup for an account on a specific date",
)
async def get_rollup(
    account_id: str,
    date: date = Query(..., description="Rollup date in YYYY-MM-DD format"),
) -> RollupOut:
    async with get_session() as session:
        from sqlalchemy import text

        row = await session.execute(
            text(
                "SELECT account_id, rollup_date, total_credits, total_debits, "
                "       net_paise, event_count "
                "FROM daily_rollups "
                "WHERE account_id = :aid AND rollup_date = :d"
            ),
            {"aid": account_id, "d": date},
        )
        row = row.fetchone()
        if row is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"No rollup for account '{account_id}' on {date}.",
            )

        return RollupOut(
            account_id=row.account_id,
            rollup_date=row.rollup_date,
            total_credits=row.total_credits,
            total_debits=row.total_debits,
            net_paise=row.net_paise,
            event_count=row.event_count,
        )
