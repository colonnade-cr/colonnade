# queryflow

Batteries-included umbrella meta-shard for **QueryFlow**, a streaming-first, extensible columnar query engine and database framework written in Crystal. Equivalent to an all-in-one Apache DataFusion + Arroyo + Arrow + Parquet + Flight + ADBC + Connectors distribution, it brings together QueryFlow's modular ecosystem—25 `queryflow-*` shards (`queryflow` plus 24 specialized `queryflow-*` shards), the `arrow-cr/*` columnar/format/protocol shards, `object-store-cr/*` cloud storage backends, `sql-parser-cr/sql-parser`, and `Qard/protobuf.cr`—under a single `require "queryflow"` entry point.

## Features

- **Unified columnar & streaming SQL stack:** Pulls in off-GC 64-byte aligned Arrow arrays (`arrow-cr/arrow`), binary semi-structured Variant encoding (`arrow-cr/arrow-variant`), shared QueryFlow domain types (`queryflow-common`), multi-dialect SQL parsing (`sql-parser-cr/sql-parser`), logical/physical optimizers, stateful & `EMIT CHANGES` operators (`queryflow-engine`), and built-in scalar/Variant/observability/sketch UDFs (`queryflow-functions`).
- **Storage formats, cloud object stores & lakehouse tables:** Built-in support for Apache Parquet (`arrow-parquet`), Vortex (`arrow-vortex`), Arrow IPC / Feather v2 (`arrow-ipc`), Avro (`arrow-avro`), ORC (`arrow-orc`), Delta Lake (`arrow-delta`), Apache Iceberg v2 & Iceberg REST Catalog (`arrow-iceberg`), DuckLake (`arrow-ducklake`), S3/GCS/Azure/Local/HTTP object stores (`object-store`, `object-store-s3`, `object-store-gcs`, `object-store-azure`), embedded LSM (`queryflow-lsm`), and hot/cold tiered storage (`queryflow-tiered-storage`). Requiring `queryflow` automatically registers `PARQUET`, `VORTEX`, `AVRO`, and `ORC` external table formats (`CREATE EXTERNAL TABLE ... STORED AS ...`) and `COPY ... TO` writers on `QueryFlow::Session`.
- **Specialized search, indexing & analytics:** Cache-line-aligned Split-Block Bloom Filters (`queryflow-bloom`), vector similarity & HNSW indexing (`queryflow-vector`), full-text BM25 inverted index (`queryflow-search`), geospatial `ST_*` & R-Tree indexing (`queryflow-geo`), and OpenTelemetry OTLP ingestion (`queryflow-otel`, backed by `Qard/otlp.cr` and `Qard/protobuf.cr`).
- **ADBC & Arrow Flight / Flight SQL:** Pure-Crystal ADBC 1.1.0 embedded driver and federated catalog/table providers (`QueryFlow::ADBC::LocalDriver`, `QueryFlow::ADBC::AdbcTableProvider`, `QueryFlow::ADBC::AdbcCatalog` over `arrow-adbc`), plus session-backed Arrow Flight and Arrow Flight SQL services (`QueryFlow::Flight::QueryFlowFlightService`, `QueryFlow::Flight::FlightSqlService` over `arrow-flight` and `arrow-flight-sql`).
- **Wire protocols & APIs:** PostgreSQL Wire Protocol v3 (`queryflow-pg`), reactive `LiveFrame` streaming (`queryflow-live-flight`), and HTTP/SSE/WebSocket SQL + PromQL API (`queryflow-http-api`).
- **Connectors, federation & distribution:** NDJSON/CSV/Listing/Debezium CDC (`queryflow-connectors`), Kafka (`queryflow-kafka` backed by `Qard/kafka.cr`), NATS/JetStream (`queryflow-nats`), SQLite & PostgreSQL federation (`queryflow-db-federation`), SWIM gossip clustering (`queryflow-cluster` backed by `Qard/swim.cr`), Substrait plans (`queryflow-substrait`), PromQL (`queryflow-promql` backed by `Qard/promql.cr`), and multi-stage distributed execution (`queryflow-distributed`).
- **Observability, tracing & CLI:** Distributed trace span propagation (`queryflow-tracing`), per-operator `EXPLAIN ANALYZE` & virtual `system.*` catalog (`queryflow-metrics`), and the interactive `queryflow` SQL REPL (`queryflow-cli`).

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  queryflow:
    github: queryflow-cr/queryflow
    branch: main
```

**Native prerequisites:** Installing the full umbrella shard pulls in `arrow-vortex`, `arrow-parquet`, `queryflow-db-federation`, and TLS/Zstd integrations, which require:
- `libzstd-dev` and `pkg-config` (Zstd compression for Parquet, Vortex, LSM, Flight, OTLP, Connectors)
- `lld` (Linux only; Crystal uses it by itself once it is installed). GNU ld takes Crystal method names with an `@` for versioned symbols and can hold only 32,767 of them. A program with more, such as a debug build of the engine specs, then fails to start with `symbol lookup error: undefined symbol: dl_iterate_phdr`
- `libssl-dev` (OpenSSL for TLS, S3/GCS/Azure signing, JWKS, and PostgreSQL wire/federation)
- `libsqlite3-dev` (SQLite3 federation via `queryflow-db-federation`)
- Rust toolchain (`cargo` / `rustc`) for building `arrow-vortex`'s static `pco_shim` (`make -C native` runs automatically via `postinstall`)

## Quick Example

```crystal
require "queryflow"

pool = Arrow::MemoryPool.new
session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
session.register_builtin_functions

# Register external data (Parquet, Vortex, Avro, ORC, Delta, Iceberg, CSV, NDJSON, S3/GCS/Azure, etc.)
session.register_parquet("sales", "file:///data/sales.parquet")

plan = session.sql(<<-SQL)
  SELECT region, SUM(amount) AS revenue, COUNT(*) AS orders
  FROM sales
  WHERE region IS NOT NULL
  GROUP BY region
  ORDER BY revenue DESC
SQL

batches = session.collect(plan)
puts QueryFlow::CLI::TableFormatter.format(plan.schema, batches)
batches.each(&.release)
```

### ADBC & Flight SQL Integration

```crystal
require "queryflow"

# Embedded ADBC 1.1.0 driver over a QueryFlow::Session.
# Uses all CPU cores when compiled with -Dexecution_context.
driver = QueryFlow::ADBC::LocalDriver.new
db = driver.open
conn = db.connect
stmt = conn.new_statement
stmt.sql_query = "SELECT 1 + 2 AS answer"
result = stmt.execute_query
result.each_batch(&.release)
stmt.close
conn.close
db.close

# Arrow Flight SQL service backed by a QueryFlow::Session
session = QueryFlow::Session.new
flight_sql = QueryFlow::Flight::FlightSqlService.new(session, location_uri: "grpc://127.0.0.1:8815")
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```

## License

MIT — see [LICENSE](LICENSE).
