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
require "queryflow-common"
require "sql-parser"
require "object-store"
require "object-store-s3"
require "object-store-gcs"
require "object-store-azure"
require "queryflow-engine"
require "queryflow-metrics"
require "queryflow-lsm"
require "queryflow-tiered-storage"
require "queryflow-functions"
require "queryflow-vector"
require "queryflow-search"
require "queryflow-geo"
require "protobuf"
require "queryflow-substrait"
require "queryflow-cluster"
require "queryflow-live-flight"
require "queryflow-pg"
require "queryflow-connectors"
require "queryflow-nats"
require "queryflow-kafka"
require "queryflow-db-federation"
require "queryflow-otel"
require "queryflow-http-api"
require "queryflow-distributed"
require "queryflow-promql"
require "queryflow-bloom"
require "queryflow-tracing"
require "queryflow-cli"

require "./queryflow/flight/queryflow_flight_service"
require "./queryflow/flight/flight_sql_service"
require "./queryflow/adbc/local_driver"
require "./queryflow/adbc/table_provider"

# Batteries-included umbrella entry point for **QueryFlow**, a streaming-first,
# extensible columnar query engine and database framework in Crystal.
#
# Requiring `"queryflow"` loads all modular `queryflow-*`, `arrow-cr/*`,
# `object-store-cr/*`, and `sql-parser` shards, registers `PARQUET`, `VORTEX`,
# `AVRO`, and `ORC` external table formats and `COPY` writers on
# `QueryFlow::Session`, and exposes `QueryFlow::ADBC` and `QueryFlow::Flight`.
#
# ```
# require "queryflow"
#
# pool = Arrow::MemoryPool.new
# session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
# session.register_builtin_functions
#
# plan = session.sql("SELECT UPPER('queryflow') AS engine, 1 + 2 AS answer")
# batches = session.collect(plan)
# puts QueryFlow::CLI::TableFormatter.format(plan.schema, batches)
# batches.each(&.release)
# ```
module QueryFlow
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
