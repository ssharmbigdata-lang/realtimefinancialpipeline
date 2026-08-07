"""
HTTP ingestion endpoint — accepts a single event via POST /events.
Useful for manual testing and as an alternative to Kafka for small-scale use.
"""
from fastapi import APIRouter, HTTPException, status

from src.database import get_raw_connection
from src.ingestion.processor import ProcessResult, process_event
from src.schemas import TransactionEvent

router = APIRouter(prefix="/events", tags=["ingestion"])


@router.post(
    "",
    status_code=status.HTTP_202_ACCEPTED,
    summary="Ingest a single transaction event",
)
async def ingest_event(event: TransactionEvent) -> dict:
    """
    Accept a transaction event and apply it to all aggregates atomically.
    Duplicate events (same event_id) are accepted but ignored — returns status=duplicate.
    """
    conn = await get_raw_connection()
    try:
        outcome = await process_event(conn, event)
        return {
            "event_id": outcome.event_id,
            "status": outcome.result.value,   # "applied" | "duplicate"
        }
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=str(exc),
        ) from exc
    finally:
        await conn.close()
