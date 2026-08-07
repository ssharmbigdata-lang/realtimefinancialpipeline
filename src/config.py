"""
Application configuration — loaded from environment variables / .env file.
"""
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    # PostgreSQL
    database_url: str = (
        "postgresql+asyncpg://pipeline:pipeline_secret@localhost:5432/financial_pipeline"
    )

    # Kafka
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_topic: str = "transactions"
    kafka_consumer_group: str = "pipeline-workers"
    kafka_num_workers: int = 4

    # API
    api_host: str = "0.0.0.0"
    api_port: int = 8000

    # Ingestion mode
    ingest_mode: str = "kafka"  # "kafka" | "http"


settings = Settings()
