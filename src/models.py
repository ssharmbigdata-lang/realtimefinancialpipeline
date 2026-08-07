"""
SQLAlchemy ORM models for the financial pipeline.
All monetary values are stored as BIGINT (paise) — never float.
"""
from datetime import date, datetime
from typing import Optional

from sqlalchemy import BigInteger, Date, DateTime, Index, Integer, Text, func
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class Event(Base):
    """
    Immutable record of every ingested event.
    The PRIMARY KEY on event_id is the idempotency key:
    INSERT ... ON CONFLICT (event_id) DO NOTHING ensures
    a duplicate event can never double-count.
    """

    __tablename__ = "events"

    event_id: Mapped[str] = mapped_column(Text, primary_key=True)
    account_id: Mapped[str] = mapped_column(Text, nullable=False, index=True)
    instrument: Mapped[str] = mapped_column(Text, nullable=False)
    amount_paise: Mapped[int] = mapped_column(BigInteger, nullable=False)
    type: Mapped[str] = mapped_column(Text, nullable=False)       # BUY|SELL|CREDIT|DEBIT
    event_time: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    producer_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    processed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )

    __table_args__ = (
        Index("ix_events_account_event_time", "account_id", "event_time"),
    )


class AccountBalance(Base):
    """
    Running balance (paise) per account.
    Updated atomically: UPDATE ... SET balance_paise = balance_paise + delta
    — never read-modify-write in application code.
    """

    __tablename__ = "account_balances"

    account_id: Mapped[str] = mapped_column(Text, primary_key=True)
    balance_paise: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )


class AccountPosition(Base):
    """
    Net position per (account, instrument).
    BUY adds; SELL subtracts. CREDIT/DEBIT do not affect positions.
    """

    __tablename__ = "account_positions"

    account_id: Mapped[str] = mapped_column(Text, primary_key=True)
    instrument: Mapped[str] = mapped_column(Text, primary_key=True)
    net_position: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )


class DailyRollup(Base):
    """
    Per-account daily aggregate, keyed by the DATE of event_time — NOT arrival time.
    Late events for past dates will correctly UPDATE the past rollup row.
    """

    __tablename__ = "daily_rollups"

    account_id: Mapped[str] = mapped_column(Text, primary_key=True)
    rollup_date: Mapped[date] = mapped_column(Date, primary_key=True)
    total_credits: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    total_debits: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    net_paise: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    event_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
