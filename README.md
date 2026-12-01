# PostgreSQL CDC Pipeline

Captures inserts, updates and deletes from a PostgreSQL `customers` table and keeps a Delta table in sync.

**Flow:** PostgreSQL (logical replication) → Debezium Server → Azure Event Hubs → Spark Structured Streaming → Delta (Bronze → Silver)

- **Bronze** (`customers_bronze`): every change event as received, append-only.
- **Silver** (`customers_silver`): current state of the table, built with `MERGE`. Deletes remove the row.

## Approaches compared

| | Debezium Server + Event Hubs (used) | Debezium + Kafka Connect | JDBC polling on `updated_at` |
|---|---|---|---|
| Latency | Seconds | Seconds | Depends on poll interval |
| Ops complexity | Low, one container | High, Connect cluster to run | Low |
| Cost | Small container + Event Hubs | Connect workers + brokers | Cheapest |
| Deletes | `op='d'` event with full old row | `op='d'` + optional tombstones | Hard deletes are missed |

I went with Debezium Server because it reads the WAL (so deletes and every update are captured) without running a Kafka Connect cluster, and Event Hubs gives a managed Kafka endpoint.

## Key decisions

- **Ordering:** message key is `customer_id`, so all changes for a customer land in the same partition in order. `max.in.flight.requests.per.connection=1` keeps order on retries.
- **Offsets / checkpoints:** Debezium saves the last LSN to a file on a Docker volume. Bronze and Silver each have their own Spark checkpoint, so restarts resume without reprocessing.
- **Deletes:** `REPLICA IDENTITY FULL` gives the full old row on update/delete. Silver applies `op='d'` with `MERGE ... DELETE`.
- **Tombstones:** disabled. They are only needed for Kafka log compaction, which isn't used here.
- **Duplicates:** delivery is at-least-once, so Silver keeps only the latest change per key in each batch, and the MERGE skips any event with an LSN older than what is already stored.
- **Security:** Debezium uses a DB user with only `REPLICATION` + `SELECT`. Event Hubs has a Send-only policy for Debezium and a Listen-only one for Spark. No credentials in the repo.
- **Why not Event Hubs Capture:** it writes raw Avro files and doesn't apply updates/deletes, so a MERGE step would still be needed.

## How to run

1. Create an event hub `customers-cdc` with a Send and a Listen policy (Standard tier, needed for the Kafka endpoint).
2. `cp .env.example .env` and fill in the values (including `EH_SEND_CONN_STR`).
3. `docker compose up -d`
4. Import the notebooks into Databricks, set `EH_LISTEN_CONN_STR`, then run `01_bronze_ingestion` and `02_silver_merge`.

## Verification

`notebooks/verification_notebook.ipynb` takes a baseline, runs `postgres/test_changes.sql`, processes the events and compares Silver with the expected Postgres state.

Covered: insert, update, two updates on the same row, delete, and insert followed by delete. Result: **PASS**.

## Known limitations

- Uses `availableNow` because Databricks Free Edition is serverless. On a normal cluster this would be a continuous `processingTime` trigger.
- Connection string is set as a session variable. In production it would come from a Key Vault-backed secret scope, and the two notebooks would run as one Databricks job.
- Event Hubs retention is 24h, so Bronze must not stay down longer than that.
