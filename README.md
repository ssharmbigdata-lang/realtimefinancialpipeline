# Real-Time Transaction Aggregation & Reconciliation Pipeline

A production-grade financial event ingestion pipeline built with **Python, Kafka, PostgreSQL, and FastAPI**.

Handles exactly-once semantics, out-of-order events, concurrent workers, and crash recovery — by design.

---

## Quick Start

### Prerequisites
- Docker & Docker Compose
- Python 3.11+

### 1. Clone and install

```bash
git clone <your-repo-url>
cd realtimefinancialpipeline

python -m venv .venv
source .venv/bin/activate

pip install -e ".[dev]"
```

### 2. Copy environment config

```bash
cp .env.example .env
```

### 3. Start infrastructure (Kafka + PostgreSQL)

```bash
docker-compose up -d
# Wait for healthy status (~30 seconds)
docker-compose ps
```

### 4. Start the Kafka consumer workers

```bash
python -m src.main --workers 4
```

### 5. Start the Query API (separate terminal)

```bash
uvicorn src.api.main:app --reload --host 0.0.0.0 --port 8000
```

API docs: http://localhost:8000/docs

---

## Running the Test Suite

> **No manual infrastructure required.** Tests use Testcontainers to spin up ephemeral Kafka and PostgreSQL instances automatically.

```bash
# From a clean clone — just run:
pytest tests/ -v --tb=short
```

Expected output:
```
tests/test_idempotency.py::test_single_event_applied                    PASSED
tests/test_idempotency.py::test_duplicate_event_skipped                 PASSED
tests/test_idempotency.py::test_full_replay_idempotent                  PASSED
tests/test_idempotency.py::test_debit_reduces_balance                   PASSED
tests/test_out_of_order.py::test_out_of_order_balance_correct           PASSED
tests/test_out_of_order.py::test_late_event_corrects_past_rollup        PASSED
tests/test_out_of_order.py::test_rollup_date_is_event_time_not_wall_clock PASSED
tests/test_out_of_order.py::test_mixed_event_types_out_of_order         PASSED
tests/test_concurrency.py::test_concurrent_workers_no_lost_updates      PASSED
tests/test_concurrency.py::test_concurrent_duplicate_events_no_double_count PASSED
tests/test_concurrency.py::test_concurrent_mixed_event_types            PASSED
tests/test_replay.py::test_full_replay_produces_identical_aggregates    PASSED
tests/test_replay.py::test_partial_replay_after_simulated_crash         PASSED
```

---

## Smoke Test (Manual)

```bash
# Ingest an event via HTTP
curl -X POST http://localhost:8000/events \
  -H "Content-Type: application/json" \
  -d '{
    "event_id": "evt-001",
    "account_id": "ACC123",
    "instrument": "INFY",
    "amount_paise": 1234500,
    "type": "CREDIT",
    "event_time": "2026-07-31T10:00:00Z",
    "producer_seq": 1
  }'

# Query aggregates
curl http://localhost:8000/accounts/ACC123/aggregates

# Query daily rollup
curl "http://localhost:8000/accounts/ACC123/rollup?date=2026-07-31"
```

---

## Architecture

```
Event Producer
    │
    ▼ (JSON events)
Kafka topic: `transactions` (partitioned by account_id)
    │
    ├── Worker 0 ──┐
    ├── Worker 1 ──┤
    ├── Worker 2 ──┤  → PostgreSQL (atomic upserts)
    └── Worker N ──┘
                   │
                   ▼
            FastAPI Query API
```

### Key Design Decisions

| Concern | Approach |
|---|---|
| Idempotency | `INSERT ... ON CONFLICT (event_id) DO NOTHING` — duplicate = no-op |
| Out-of-order | Rollups keyed by `event_time.date()`, not arrival time |
| Concurrency | Kafka partition by `account_id` + atomic `UPDATE balance = balance + delta` |
| Replay safety | Kafka offset committed **after** DB transaction commits |
| Money | `BIGINT` paise everywhere — zero floats |

---

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `DATABASE_URL` | `postgresql+asyncpg://pipeline:pipeline_secret@localhost:5432/financial_pipeline` | Async PostgreSQL DSN |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker address |
| `KAFKA_TOPIC` | `transactions` | Topic to consume from |
| `KAFKA_CONSUMER_GROUP` | `pipeline-workers` | Consumer group ID |
| `KAFKA_NUM_WORKERS` | `4` | Number of parallel consumer threads |
| `API_HOST` | `0.0.0.0` | API bind address |
| `API_PORT` | `8000` | API port |

---

## Project Structure

```
realtimefinancialpipeline/
├── docker-compose.yml
├── pyproject.toml
├── .env.example
├── src/
│   ├── config.py              # Settings
│   ├── models.py              # SQLAlchemy ORM
│   ├── database.py            # Async DB pool
│   ├── schemas.py             # Pydantic event schema
│   ├── main.py                # CLI entrypoint (Kafka workers)
│   ├── aggregates/
│   │   └── updater.py         # Delta calculation (CREDIT/DEBIT/BUY/SELL)
│   ├── ingestion/
│   │   ├── processor.py       # Core idempotent processor
│   │   ├── consumer.py        # Kafka consumer workers
│   │   └── http_ingest.py     # HTTP POST /events
│   └── api/
│       ├── main.py            # FastAPI app
│       └── routes.py          # Query endpoints
├── tests/
│   ├── conftest.py            # Testcontainers setup
│   ├── test_idempotency.py
│   ├── test_out_of_order.py
│   ├── test_concurrency.py
│   └── test_replay.py
└── design_writeup.md
```
