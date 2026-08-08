# Design Write-Up: Real-Time Transaction Aggregation & Reconciliation Pipeline

## Architecture Overview

```mermaid
flowchart TD
    %% Data Sources
    subgraph Ingestion Layer
        S[Event Producers]
        K["Kafka Topic: transactions<br/>Partitioned by account_id hash"]
    end

    %% Processing
    subgraph Processing Layer
        W1[Worker Thread 1]
        W2[Worker Thread 2]
        WN[Worker Thread N]
        note1[Micro-batches up to 100 events]
    end

    %% Persistence
    subgraph Storage Layer
        DB[("PostgreSQL Primary<br/>Idempotency & Aggregates")]
        RR[("PostgreSQL Read Replica")]
        
        subgraph Tables
            E["events: Idempotency gate"]
            B[account_balances]
            P[account_positions]
            D[daily_rollups]
        end
        DB --- Tables
    end

    %% Access
    subgraph Serving Layer
        API["Query API / CLI"]
        Client["End Users / Downstream"]
    end

    %% Flow
    S -->|"Raw Events (JSON)"| K
    
    K -->|"account_id routing"| W1
    K -->|"account_id routing"| W2
    K -->|"account_id routing"| WN
    
    W1 -->|"SQL Transaction:<br/>1. Insert Event (DO NOTHING)<br/>2. Upsert Aggregates"| DB
    W2 -->|"SQL Transaction"| DB
    WN -->|"SQL Transaction"| DB
    
    DB -.->|"Async Replication"| RR
    
    RR -->|"Read Aggregates"| API
    API -->|"JSON/CLI Output"| Client
```

## Key Design Decisions & Trade-offs

### 1. Delivery Guarantee & Idempotency

**Approach**: Every event is applied inside a **single PostgreSQL transaction** using `INSERT INTO events ... ON CONFLICT (event_id) DO NOTHING` as an idempotency gate. If 0 rows are inserted (event already seen), the entire aggregate update is skipped — the transaction returns immediately.

All subsequent upserts (`account_balances`, `account_positions`, `daily_rollups`) use `ON CONFLICT ... DO UPDATE SET col = col + delta`, which is **atomic at the database level** — no read-modify-write in application code eliminates the ABA problem.

**Trade-off**: Using PostgreSQL as both the idempotency store and aggregate store means a single write path, which simplifies reasoning but makes the DB the single point of scaling. At very high throughput this would require sharding by `account_id` range.

### 2. Out-of-Order & Late Events

`daily_rollups.rollup_date` is always set to `DATE(event.event_time)` — never `DATE(NOW())`. This means a late event arriving today with `event_time` from 7 days ago will correctly UPDATE the 7-days-ago rollup row, not today's. There is no watermarking, windowing, or time-based flushing — the DB row IS the state.

**Trade-off**: We tolerate arbitrarily late events without any expiry. For a true production system, late events beyond a configurable window would be logged to a dead-letter queue and flagged for manual reconciliation.

### 3. Concurrency Safety

Kafka partitions the `transactions` topic by `account_id` hash. This routes all events for a given account to the same Kafka partition, which is consumed by exactly one worker thread at any time — eliminating cross-worker contention for hot rows **by design** at the partition level.

For defense-in-depth, the DB update is `UPDATE balance = balance + delta` (not fetch-then-update), which PostgreSQL executes atomically under row-level locking — safe even if two workers somehow process the same account concurrently.

**Trade-off**: Hot accounts (e.g., a market maker with 10,000 events/sec) can lag behind cooler accounts on the same partition. Mitigation: detect hot-account lag in Kafka consumer group lag metrics and route hot accounts to dedicated high-throughput partitions.

### 4. Restart / Replay Safety

Kafka offsets are committed **only after** the DB transaction commits. Crash scenarios:

| Crash point | Outcome |
|---|---|
| Before DB write | Kafka re-delivers → processed normally |
| After DB write, before offset commit | Kafka re-delivers → `ON CONFLICT DO NOTHING` skips it |
| After offset commit | Event not re-delivered — safe |

**Trade-off**: "At-least-once" delivery from Kafka + idempotent DB upsert = exactly-once effect. The only risk is if the DB commit succeeds but the process crashes before returning, causing a silent duplicate on next delivery — handled by the idempotency gate.

### 5. Money as Integer Paise

All amounts are `BIGINT` (integer paise). The API, schemas, and DB never use `FLOAT`, `DECIMAL`, or `NUMERIC`. Display formatting (e.g., ₹ 12,345.00) is the client's responsibility. This eliminates all floating-point rounding errors.

---

## How It Scales (~10k events/sec)

| Layer | Strategy |
|---|---|
| **Kafka partitioning** | 8+ partitions by `account_id` hash → linear horizontal scale by adding workers |
| **Micro-batching** | Each worker polls up to 100 events per DB roundtrip → ~100× fewer transactions than event-per-transaction |
| **Connection isolation** | Each worker owns its own `asyncpg` connection — no pool lock contention |
| **Hot accounts** | Detected via partition lag; assigned dedicated partitions or rate-limited upstream |
| **Read scaling** | Query API reads from a PostgreSQL read replica; writes go to primary |
| **State size** | `account_balances`: O(accounts); `account_positions`: O(accounts × instruments); `daily_rollups`: O(accounts × days) — all bounded and index-friendly |

At 10k events/sec with 8 partitions and 4 workers each processing ~100-event micro-batches, a single PostgreSQL instance handles this comfortably. Beyond ~50k events/sec, the next step is partitioned tables (by `account_id` range) and connection pooling via PgBouncer.

---

## What I'd Do With More Time

1. **Alembic migrations** instead of `metadata.create_all()` — proper schema versioning
2. **Dead-letter queue** for malformed or excessively late events
3. **Prometheus metrics** on per-partition lag, duplicate rate, p99 processing latency
4. **Read replica routing** in the query API
5. **Integration test for the Kafka consumer** end-to-end (produce → consume → assert DB)
6. **Hot-account detection** and dedicated partition routing

---

## AI vs. My Own Decisions

- **Architecture (PostgreSQL idempotency pattern, partition-by-account_id)**: My decision. I deliberately chose PostgreSQL over Redis or an in-memory cache as the idempotency store because it provides durability and transactional consistency with zero additional infrastructure.
- **`ON CONFLICT DO NOTHING` as idempotency gate**: My design — I directed the implementation of this pattern specifically.
- **`event_time` for rollup date (not wall-clock)**: My explicit requirement, addressing the late-event correctness problem.
- **Kafka offset commit ordering**: My decision after evaluating the crash safety matrix.
- **AI assistance**: Used for boilerplate (Pydantic validators, FastAPI route scaffolding, pytest fixtures). All correctness-critical logic (processor.py, updater.py, concurrency design) was designed and verified by me.
