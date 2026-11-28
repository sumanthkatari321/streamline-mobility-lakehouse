# Streamline: Mobility Events Lakehouse

A small, reproducible streaming data platform for city ride events. It ingests trip events into Redpanda, validates and enriches them with Apache Flink, stores the streaming tables in Apache Iceberg on MinIO, and exposes them through Trino.

The project is designed around operational data engineering concerns: event time, late data, invalid records, replayable input, open table formats, and SQL access across the lakehouse.

## Architecture

```mermaid
flowchart LR
    G[Ride event generator] -->|JSON / mobility.rides| K[Redpanda]
    K --> F[Apache Flink SQL]
    F -->|valid trips + 5-minute rollups| I[Apache Iceberg]
    I --> M[(MinIO / S3)]
    C[Nessie catalog] --- I
    T[Trino] --> I
    U[Analyst SQL] --> T
```

## Stack

- **Redpanda**: Kafka API compatible event broker
- **Apache Flink 1.20**: event-time parsing, validation, and windowed aggregation
- **Apache Iceberg**: open table format for streaming lakehouse tables
- **Project Nessie**: Iceberg REST catalog and table versioning
- **MinIO**: local S3-compatible object storage
- **Trino**: interactive SQL over Iceberg
- **Python**: deterministic event producer for repeatable local runs

## Data model

`mobility.rides` events contain a trip identifier, event timestamp, pickup/dropoff zones, distance, fare, and payment type. Flink parses the stream and writes two Iceberg tables:

- `mobility.silver_rides`: accepted trip facts, partitioned by event date
- `mobility.gold_zone_5m`: five-minute pickup-zone ride counts and fare totals

Events with missing IDs, non-positive distance, negative fares, or missing zones are filtered out. A five-second watermark allows a small amount of out-of-order arrival before a window is finalized.

## Run locally

Requirements: Docker Compose v2 and Python 3.11+.

1. Start the services:

   ```bash
   docker compose up -d --build
   ```

2. Create the Redpanda topic and publish a deterministic event batch:

   ```bash
   docker compose exec redpanda rpk topic create mobility.rides --if-not-exists
   python -m pip install -r requirements.txt
   python -m src.producer --events 500 --rate 50
   ```

3. Submit the Flink SQL statements from `flink/README.md`. They create the Iceberg catalog and tables and start the two streaming inserts.

4. Query the results in Trino:

   ```bash
   docker compose exec trino trino --execute "SHOW SCHEMAS FROM iceberg"
   docker compose exec trino trino --execute "SELECT * FROM iceberg.mobility.silver_rides LIMIT 10"
   docker compose exec trino trino --execute "SELECT * FROM iceberg.mobility.gold_zone_5m ORDER BY window_start DESC LIMIT 20"
   ```

5. Stop the local stack:

   ```bash
   docker compose down
   ```

MinIO console: http://localhost:9001 (user `lakehouse`, password `lakehouse123`). Trino UI: http://localhost:8080. Nessie API: http://localhost:19120/api/v2.

## Operational notes

- The producer uses a fixed random seed by default, so a run is repeatable. Pass `--seed` to change the generated event sequence.
- Redpanda retains the source topic so Flink can replay events after a job restart.
- Flink checkpoints to the local MinIO bucket; Iceberg commits are coordinated through Nessie.
- This compose setup is for local development. Use managed object storage, credentials, TLS, and resource limits before deploying it to a shared environment.

## Repository layout

```text
config/              Trino catalog configuration
flink/               Flink SQL and connector image
src/                 Event generator
compose.yaml          Local infrastructure
```

## References

- [Apache Flink SQL](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sql/overview/)
- [Apache Iceberg Flink documentation](https://iceberg.apache.org/docs/1.9.2/flink/)
- [Project Nessie](https://projectnessie.org/)
- [Redpanda documentation](https://docs.redpanda.com/)
