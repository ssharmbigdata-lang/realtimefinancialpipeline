"""
Pydantic schema for a transaction event.

Enforces that amount_paise is an integer (never float)
and that event_time is timezone-aware.
"""
from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field, field_validator


EventType = Literal["BUY", "SELL", "CREDIT", "DEBIT"]


class TransactionEvent(BaseModel):
    event_id: str = Field(..., description="Globally unique event identifier (idempotency key)")
    account_id: str = Field(..., description="Account identifier")
    instrument: str = Field(..., description="Instrument symbol, e.g. INFY")
    amount_paise: int = Field(..., ge=0, description="Amount in integer paise — never float")
    type: EventType = Field(..., description="BUY | SELL | CREDIT | DEBIT")
    event_time: datetime = Field(..., description="Event timestamp (timezone-aware)")
    producer_seq: int = Field(..., description="Producer sequence number")

    @field_validator("type", mode="before")
    @classmethod
    def normalise_type(cls, v: str) -> str:
        return v.upper()

    @field_validator("event_time", mode="after")
    @classmethod
    def require_timezone(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            raise ValueError("event_time must be timezone-aware (e.g. UTC)")
        return v
