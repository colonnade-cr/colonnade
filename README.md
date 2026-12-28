# colonnade

Batteries-included umbrella meta-shard for **Colonnade**, a streaming-first, extensible columnar query engine and database framework written in Crystal. Equivalent to an all-in-one Apache DataFusion + Arroyo + Arrow + Parquet + Flight + ADBC + Connectors distribution, it brings together Colonnade's modular ecosystem—25 `colonnade-*` shards (`colonnade` plus 24 specialized `colonnade-*` shards), the `arrow-cr/*` columnar/format/protocol shards, `object-store-cr/*` cloud storage backends, `sql-parser-cr/sql-parser`, and `Qard/protobuf.cr`—under a single `require "colonnade"` entry point.

## Features

- **Unified columnar & streaming SQL stack:** Pulls in off-GC 64-byte aligned Arrow arrays (`arrow-cr/arrow`), binary semi-structured Variant encoding (`arrow-cr/arrow-variant`), shared Colonnade domain types (`colonnade-common`), multi-dialect SQL parsing (`sql-parser-cr/sql-parser`), logical/physical optimizers, stateful & `EMIT CHANGES` operators (`colonnade-engine`), and built-in scalar/Variant/observability/sketch UDFs (`colonnade-functions`).
- **Storage formats, cloud object stores & lakehouse tables:** Built-in support for Apache Parquet (`arrow-parquet`), Vortex (`arrow-vortex`), Arrow IPC / Feather v2 (`arrow-ipc`), Avro (`arrow-avro`), ORC (`arrow-orc`), Delta Lake (`arrow-delta`), Apache Iceberg v2 & Iceberg REST Catalog (`arrow-iceberg`), DuckLake (`arrow-ducklake`), S3/GCS/Azure/Local/HTTP object stores (`object-store`, `object-store-s3`, `object-store-gcs`, `object-store-azure`), embedded LSM (`colonnade-lsm`), and hot/cold tiered storage (`colonnade-tiered-storage`). Requiring `colonnade` automatically registers `PARQUET`, `VORTEX`, `AVRO`, and `ORC` external table formats (`CREATE EXTERNAL TABLE ... STORED AS ...`) and `COPY ... TO` writers on `Colonnade::Session`.
- **Specialized search, indexing & analytics:** Cache-line-aligned Split-Block Bloom Filters (`colonnade-bloom`), vector similarity & HNSW indexing (`colonnade-vector`), full-text BM25 inverted index (`colonnade-search`), geospatial `ST_*` & R-Tree indexing (`colonnade-geo`), and OpenTelemetry OTLP ingestion (`colonnade-otel`, backed by `Qard/otlp.cr` and `Qard/protobuf.cr`).
- **ADBC & Arrow Flight / Flight SQL:** Pure-Crystal ADBC 1.1.0 embedded driver and federated catalog/table providers (`Colonnade::ADBC::LocalDriver`, `Colonnade::ADBC::AdbcTableProvider`, `Colonnade::ADBC::AdbcCatalog` over `arrow-adbc`), plus session-backed Arrow Flight and Arrow Flight SQL services (`Colonnade::Flight::ColonnadeFlightService`, `Colonnade::Flight::FlightSqlService` over `arrow-flight` and `arrow-flight-sql`).
- **Wire protocols & APIs:** PostgreSQL Wire Protocol v3 (`colonnade-pg`), reactive `LiveFrame` streaming (`colonnade-live-flight`), and HTTP/SSE/WebSocket SQL + PromQL API (`colonnade-http-api`).
- **Connectors, federation & distribution:** NDJSON/CSV/Listing/Debezium CDC (`colonnade-connectors`), Kafka (`colonnade-kafka` backed by `Qard/kafka.cr`), NATS/JetStream (`colonnade-nats`), SQLite & PostgreSQL federation (`colonnade-db-federation`), SWIM gossip clustering (`colonnade-cluster` backed by `Qard/swim.cr`), Substrait plans (`colonnade-substrait`), PromQL (`colonnade-promql` backed by `Qard/promql.cr`), and multi-stage distributed execution (`colonnade-distributed`).
- **Observability, tracing & CLI:** Distributed trace span propagation (`colonnade-tracing`), per-operator `EXPLAIN ANALYZE` & virtual `system.*` catalog (`colonnade-metrics`), and the interactive `colonnade` SQL REPL (`colonnade-cli`).

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  colonnade:
    github: colonnade-cr/colonnade
    branch: main
```

**Native prerequisites:** Installing the full umbrella shard pulls in `arrow-vortex`, `arrow-parquet`, `colonnade-db-federation`, and TLS/Zstd integrations, which require:
- `libzstd-dev` and `pkg-config` (Zstd compression for Parquet, Vortex, LSM, Flight, OTLP, Connectors)
- `lld` (Linux only; Crystal uses it by itself once it is installed). GNU ld takes Crystal method names with an `@` for versioned symbols and can hold only 32,767 of them. A program with more, such as a debug build of the engine specs, then fails to start with `symbol lookup error: undefined symbol: dl_iterate_phdr`
- `libssl-dev` (OpenSSL for TLS, S3/GCS/Azure signing, JWKS, and PostgreSQL wire/federation)
- `libsqlite3-dev` (SQLite3 federation via `colonnade-db-federation`)
- Rust toolchain (`cargo` / `rustc`) for building `arrow-vortex`'s static `pco_shim` (`make -C native` runs automatically via `postinstall`)

## Quick Example

```crystal
require "colonnade"

pool = Arrow::MemoryPool.new
session = Colonnade::Session.new(Colonnade::RuntimeEnv.new(memory_pool: pool))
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
puts Colonnade::CLI::TableFormatter.format(plan.schema, batches)
batches.each(&.release)
```

### ADBC & Flight SQL Integration

```crystal
require "colonnade"

# Embedded ADBC 1.1.0 driver over a Colonnade::Session.
# Uses all CPU cores when compiled with -Dexecution_context.
driver = Colonnade::ADBC::LocalDriver.new
db = driver.open
conn = db.connect
stmt = conn.new_statement
stmt.sql_query = "SELECT 1 + 2 AS answer"
result = stmt.execute_query
result.each_batch(&.release)
stmt.close
conn.close
db.close

# Arrow Flight SQL service backed by a Colonnade::Session
session = Colonnade::Session.new
flight_sql = Colonnade::Flight::FlightSqlService.new(session, location_uri: "grpc://127.0.0.1:8815")
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```

## License

MIT — see [LICENSE](LICENSE).
