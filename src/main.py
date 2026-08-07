"""
CLI entrypoint to start Kafka consumer workers.

Usage:
    python -m src.main            # uses settings from .env
    python -m src.main --workers 8
"""
import argparse
import logging
import sys

from src.config import settings
from src.database import init_db
import asyncio

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)


def main() -> None:
    parser = argparse.ArgumentParser(description="Real-Time Financial Pipeline — Kafka Consumer")
    parser.add_argument(
        "--workers",
        type=int,
        default=settings.kafka_num_workers,
        help="Number of parallel Kafka consumer workers (default: from KAFKA_NUM_WORKERS env var)",
    )
    args = parser.parse_args()

    # Create DB tables (idempotent — safe to call on every startup)
    asyncio.run(init_db())

    # Import here to avoid circular imports at module level
    from src.ingestion.consumer import run_consumers

    dsn = settings.database_url.replace("postgresql+asyncpg://", "postgresql://")
    run_consumers(db_dsn=dsn, num_workers=args.workers)


if __name__ == "__main__":
    main()
