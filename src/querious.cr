require "arrow"
require "arrow-ipc"
require "arrow-flight"
require "arrow-flight-sql"
require "arrow-adbc"
require "arrow-parquet"
require "arrow-variant"
require "arrow-avro"
require "arrow-orc"
require "arrow-vortex"
require "arrow-delta"
require "arrow-iceberg"
require "arrow-ducklake"
require "querious-common"
require "sql-parser"
require "object-store"
require "object-store-s3"
require "object-store-gcs"
require "object-store-azure"
require "querious-engine"
require "querious-metrics"
require "querious-lsm"
require "querious-tiered-storage"
require "querious-functions"
require "querious-vector"
require "querious-search"
require "querious-geo"
require "protobuf"
require "querious-substrait"
require "querious-cluster"
require "querious-live-flight"
require "querious-pg"
require "querious-connectors"
require "querious-nats"
require "querious-kafka"
require "querious-db-federation"
require "querious-otel"
require "querious-http-api"
require "querious-distributed"
require "querious-promql"
require "querious-bloom"
require "querious-tracing"
require "querious-cli"

require "./querious/flight/querious_flight_service"
require "./querious/flight/flight_sql_service"
require "./querious/adbc/local_driver"
require "./querious/adbc/table_provider"

# Batteries-included umbrella entry point for **Querious**, a streaming-first,
# extensible columnar query engine and database framework in Crystal.
#
# Requiring `"querious"` loads all modular `querious-*`, `arrow-cr/*`,
# `object-store-cr/*`, and `sql-parser` shards, registers `PARQUET`, `VORTEX`,
# `AVRO`, and `ORC` external table formats and `COPY` writers on
# `Querious::Session`, and exposes `Querious::ADBC` and `Querious::Flight`.
#
# ```
# require "querious"
#
# pool = Arrow::MemoryPool.new
# session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
# session.register_builtin_functions
#
# plan = session.sql("SELECT UPPER('querious') AS engine, 1 + 2 AS answer")
# batches = session.collect(plan)
# puts Querious::CLI::TableFormatter.format(plan.schema, batches)
# batches.each(&.release)
# ```
module Querious
  class Session
    private def register_builtin_external_formats : Nil
      previous_def
      register_external_format("PARQUET") do |sess, _name, uri, _schema, _opts|
        store, path = sess.object_stores.resolve(uri)
        IOFormat::Parquet::ParquetTable.new(store, path)
      end
      register_external_format("VORTEX") do |sess, _name, uri, _schema, _opts|
        store, path = sess.object_stores.resolve(uri)
        Vortex::VortexTable.new(store, path, memory_pool: sess.memory_pool)
      end
      register_external_format("AVRO") do |sess, _name, uri, _schema, _opts|
        store, path = sess.object_stores.resolve(uri)
        Avro::AvroTableProvider.new(store, path)
      end
      register_external_format("ORC") do |sess, _name, uri, _schema, _opts|
        store, path = sess.object_stores.resolve(uri)
        Orc::OrcTableProvider.new(store, path)
      end
      register_copy_writer("PARQUET") do |sess, plan, uri, _opts|
        sess.write_parquet(plan, uri)
      end
      register_copy_writer("VORTEX") do |sess, plan, uri, _opts|
        sess.write_vortex(plan, uri)
      end
      register_copy_writer("AVRO") do |sess, plan, uri, _opts|
        sess.write_avro(plan, uri)
      end
      register_copy_writer("ORC") do |sess, plan, uri, _opts|
        sess.write_orc(plan, uri)
      end
    end
  end
end
