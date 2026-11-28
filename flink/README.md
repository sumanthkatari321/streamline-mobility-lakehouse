# Flink SQL deployment

The SQL client keeps an unbounded `INSERT` active, so apply the schema once and submit each streaming query separately.

1. Start the local services and create the Redpanda topic as described in the root README.
2. Apply the catalog, database, source, and Iceberg table definitions:

   ```bash
   docker compose exec jobmanager ./bin/sql-client.sh -f /opt/flink/sql/ddl.sql
   ```

3. In separate terminals, submit each long-running job:

   ```bash
   docker compose exec jobmanager ./bin/sql-client.sh -f /opt/flink/sql/silver.sql
   docker compose exec jobmanager ./bin/sql-client.sh -f /opt/flink/sql/gold.sql
   ```

Keep those job sessions running. The Flink dashboard at http://localhost:8081 shows job status and checkpoints.

The bundled producer emits ISO-8601 timestamps at whole-second precision. Flink assigns event time, permits five seconds of out-of-order arrival, filters invalid business records, and writes Iceberg tables in Parquet format.
