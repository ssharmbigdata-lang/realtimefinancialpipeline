"""
FastAPI application entry point.

Lifespan:
  - startup: initialise DB pool + create all tables
  - shutdown: close DB pool gracefully
"""
from contextlib import asynccontextmanager

from fastapi import FastAPI

from src.config import settings
from src.database import close_db, init_db
from src.api.routes import router as query_router
from src.ingestion.http_ingest import router as ingest_router


@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_db()
    yield
    await close_db()


app = FastAPI(
    title="Real-Time Financial Pipeline",
    description=(
        "Ingests transaction events and maintains correct, queryable aggregates "
        "under duplication, out-of-order delivery, and failures."
    ),
    version="0.1.0",
    lifespan=lifespan,
)

app.include_router(ingest_router)
app.include_router(query_router)


@app.get("/health", tags=["ops"])
async def health() -> dict:
    return {"status": "ok"}
