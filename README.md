# querious

Batteries-included umbrella meta-shard for **Querious**, a streaming-first, extensible columnar query engine and database framework written in Crystal. Equivalent to an all-in-one Apache DataFusion + Arroyo + Arrow + Parquet + Flight + Connectors distribution, it aggregates all 32 modular `querious-*` shards under a single `require "querious"` entry point.

## Features

- **Unified columnar & streaming SQL stack:** Pulls in off-GC 64-byte aligned Arrow arrays (`arrow-cr/arrow`), shared Querious domain types (`querious-common`), multi-dialect SQL parsing (`sql-parser-cr/sql-parser`), logical/physical optimizers, stateful & `EMIT CHANGES` operators (`querious-engine`), and built-in scalar/sketch UDFs (`querious-functions`).
- **Storage formats & lakehouse tables:** Built-in support for Apache Parquet (`arrow-parquet`), Vortex (`arrow-vortex`), Arrow IPC / Feather v2 (`arrow-ipc`), Avro (`arrow-avro`), ORC (`arrow-orc`), Delta Lake (`arrow-delta`), Apache Iceberg v2 & Iceberg REST Catalog (`arrow-iceberg`), DuckLake (`arrow-ducklake`), embedded LSM (`querious-lsm`), and hot/cold tiered storage (`querious-tiered-storage`), plus automatic `PARQUET` / `VORTEX` external table & `COPY` registration on `Querious::Session`.
- **Specialized search & analytics:** Vector similarity & HNSW indexing (`querious-vector`), full-text BM25 inverted index (`querious-search`), geospatial `ST_*` & R-Tree indexing (`querious-geo`), and OpenTelemetry OTLP ingestion (`querious-otel`, backed by `Qard/otlp.cr` and `Qard/protobuf.cr`).
- **Wire protocols & APIs:** PostgreSQL Wire Protocol v3 (`querious-pg`), Arrow Flight & Flight SQL (`arrow-flight`, `arrow-flight-sql`), reactive `LiveFrame` streaming (`querious-live-flight`), and HTTP/SSE/WebSocket SQL API (`querious-http-api`).
- **Connectors, federation & distribution:** NDJSON/CSV/Listing/Debezium CDC (`querious-connectors`), Kafka (`querious-kafka` backed by `Qard/kafka.cr`), NATS/JetStream (`querious-nats`), SQLite & PostgreSQL federation (`querious-db-federation`), SWIM gossip clustering (`querious-cluster` backed by `Qard/swim.cr`), Substrait plans (`querious-substrait`), PromQL (`querious-promql` backed by `Qard/promql.cr`), and multi-stage distributed execution (`querious-distributed`).
- **Observability & CLI:** Per-operator `EXPLAIN ANALYZE` & virtual `system.*` catalog (`querious-metrics`) plus the interactive `querious` SQL REPL (`querious-cli`).

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  querious:
    github: querious-cr/querious
    branch: main
```

**Native prerequisites:** Installing the full umbrella shard pulls in `arrow-vortex`, `arrow-parquet`, `querious-db-federation`, and TLS/Zstd integrations, which require:
- `libzstd-dev` and `pkg-config` (Zstd compression for Parquet, Vortex, LSM, Flight, OTLP, Connectors)
- `libssl-dev` (OpenSSL for TLS, S3 SigV4, JWKS, and PostgreSQL wire/federation)
- `libsqlite3-dev` (SQLite3 federation via `querious-db-federation`)
- Rust toolchain (`cargo` / `rustc`) for building `arrow-vortex`'s static `pco_shim` (`make -C native` runs automatically via `postinstall`)

## Quick Example

```crystal
require "querious"

pool = Querious::Columnar::MemoryPool.new
session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
session.register_builtin_functions

# Register external data (Parquet, Vortex, Delta, Iceberg, CSV, NDJSON, S3, etc.)
session.register_parquet("sales", "file:///data/sales.parquet")

plan = session.sql(<<-SQL)
  SELECT region, SUM(amount) AS revenue, COUNT(*) AS orders
  FROM sales
  WHERE region IS NOT NULL
  GROUP BY region
  ORDER BY revenue DESC
SQL

batches = session.collect(plan)
puts Querious::CLI::TableFormatter.format(plan.schema, batches)
batches.each(&.release)
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```
