require "querious-columnar"
require "querious-sqlparser"
require "object-store"
require "object-store-s3"
require "object-store-gcs"
require "object-store-azure"
require "querious-engine"
require "querious-metrics"
require "querious-parquet"
require "querious-vortex"
require "querious-delta"
require "querious-iceberg"
require "querious-arrow-ipc"
require "querious-lsm"
require "querious-tiered-storage"
require "querious-functions"
require "querious-vector"
require "querious-search"
require "querious-geo"
require "querious-proto"
require "querious-substrait"
require "querious-cluster"
require "querious-flight"
require "querious-flight-sql"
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
require "querious-variant"
require "querious-adbc"
require "querious-catalogs"
require "querious-avro"
require "querious-orc"
require "querious-bloom"
require "querious-tracing"
require "querious-cli"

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
