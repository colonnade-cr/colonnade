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
require "colonnade-common"
require "sql-parser"
require "object-store"
require "object-store-s3"
require "object-store-gcs"
require "object-store-azure"
require "colonnade-engine"
require "colonnade-metrics"
require "colonnade-lsm"
require "colonnade-tiered-storage"
require "colonnade-functions"
require "colonnade-vector"
require "colonnade-search"
require "colonnade-geo"
require "protobuf"
require "colonnade-substrait"
require "colonnade-cluster"
require "colonnade-live-flight"
require "colonnade-pg"
require "colonnade-connectors"
require "colonnade-nats"
require "colonnade-kafka"
require "colonnade-db-federation"
require "colonnade-otel"
require "colonnade-http-api"
require "colonnade-distributed"
require "colonnade-promql"
require "colonnade-bloom"
require "colonnade-tracing"
require "colonnade-cli"

require "./colonnade/flight/colonnade_flight_service"
require "./colonnade/flight/flight_sql_service"
require "./colonnade/adbc/local_driver"
require "./colonnade/adbc/table_provider"

# Batteries-included umbrella entry point for **Colonnade**, a streaming-first,
# extensible columnar query engine and database framework in Crystal.
#
# Requiring `"colonnade"` loads all modular `colonnade-*`, `arrow-cr/*`,
# `object-store-cr/*`, and `sql-parser` shards, registers `PARQUET`, `VORTEX`,
# `AVRO`, and `ORC` external table formats and `COPY` writers on
# `Colonnade::Session`, and exposes `Colonnade::ADBC` and `Colonnade::Flight`.
#
# ```
# require "colonnade"
#
# pool = Arrow::MemoryPool.new
# session = Colonnade::Session.new(Colonnade::RuntimeEnv.new(memory_pool: pool))
# session.register_builtin_functions
#
# plan = session.sql("SELECT UPPER('colonnade') AS engine, 1 + 2 AS answer")
# batches = session.collect(plan)
# puts Colonnade::CLI::TableFormatter.format(plan.schema, batches)
# batches.each(&.release)
# ```
module Colonnade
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
