require "sync"
require "arrow-adbc"
require "queryflow-engine"

module QueryFlow
  # Pure-Crystal Apache Arrow Database Connectivity (ADBC 1.1.0) integration
  # for QueryFlow.
  #
  # Provides both an embedded driver (`LocalDriver`) exposing any
  # `QueryFlow::Session` through the standard `Arrow::ADBC` interface and
  # federated catalog/table providers (`AdbcCatalog`, `AdbcSchemaProvider`,
  # `AdbcTableProvider`) for querying external ADBC sources from QueryFlow SQL.
  #
  # ```
  # require "queryflow"
  #
  # driver = QueryFlow::ADBC::LocalDriver.new
  # db = driver.open
  # conn = db.connect
  # stmt = conn.new_statement
  # stmt.sql_query = "SELECT 42 AS answer"
  # result = stmt.execute_query
  # result.each_batch(&.release)
  # stmt.close
  # conn.close
  # db.close
  # ```
  module ADBC
    # Pure-Crystal ADBC 1.1.0 driver backed directly by an embedded `QueryFlow::Session`.
    #
    # Supports:
    # - Ad-hoc and prepared SQL execution with `$1`/`?` parameter binding
    # - Full ADBC metadata (`get_info`, `get_objects`, `get_table_types`, `get_table_schema`)
    # - Bulk Arrow ingestion (`create`, `append`, `replace`, `create_append`) directly
    #   into `QueryFlow::MemoryTable`s on the session
    # - Zero-copy Arrow C Stream Interface (`ArrowArrayStream`) export
    #
    # ```
    # session = QueryFlow::Session.new
    # QueryFlow::ADBC::LocalDriver.register_session("queryflow://analytics", session)
    #
    # db = QueryFlow::ADBC::LocalDriver.new.open({"uri" => "queryflow://analytics"})
    # conn = db.connect
    # stmt = conn.new_statement
    # stmt.sql_query = "SELECT 1 + 1 AS two"
    # res = stmt.execute_query
    # res.each_batch(&.release)
    # stmt.close
    # conn.close
    # db.close
    # QueryFlow::ADBC::LocalDriver.unregister_session("queryflow://analytics")
    # ```
    class LocalDriver < Arrow::ADBC::Driver
      @@registry_mutex = Sync::RWLock.new
      @@registered_sessions = {} of String => QueryFlow::Session

      # Registers a `QueryFlow::Session` under a URI (e.g. `"queryflow://analytics"`) so
      # both Crystal and C ABI callers can attach to it via option `"uri"`.
      def self.register_session(uri : String, session : QueryFlow::Session) : Nil
        @@registry_mutex.write { @@registered_sessions[uri] = session }
      end

      # Removes and returns the `QueryFlow::Session` registered under `uri`, if any.
      def self.unregister_session(uri : String) : QueryFlow::Session?
        @@registry_mutex.write { @@registered_sessions.delete(uri) }
      end

      # Looks up a previously registered `QueryFlow::Session` by `uri`.
      def self.lookup_session(uri : String) : QueryFlow::Session?
        @@registry_mutex.read { @@registered_sessions[uri]? }
      end

      @@workers : QueryFlow::RuntimeEnv? = nil

      # Creates the session of a database opened without an explicit one,
      # allocating from `pool`.
      #
      # When compiled with `-Dexecution_context`, queries run across every CPU
      # core on one worker pool shared by all such sessions. Set
      # `session.config.target_partitions` (or run `SET target_partitions = 1`)
      # to change the parallelism of a single database.
      #
      # ```
      # session = QueryFlow::ADBC::LocalDriver.embedded_session(Arrow::MemoryPool.new)
      # session.config.target_partitions # => System.cpu_count
      # ```
      def self.embedded_session(pool : Arrow::MemoryPool) : QueryFlow::Session
        {% if flag?(:execution_context) %}
          workers = @@registry_mutex.write { @@workers ||= QueryFlow::RuntimeEnv.default_parallel }
          QueryFlow::Session.new(
            QueryFlow::RuntimeEnv.new(memory_pool: pool, execution_context: workers.execution_context),
            config: QueryFlow::SessionConfig.new(target_partitions: workers.target_partitions),
          )
        {% else %}
          QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
        {% end %}
      end

      # Optional default `QueryFlow::Session` attached to databases opened by this driver.
      getter default_session : QueryFlow::Session?
      # Optional default `Arrow::MemoryPool` used for allocations on opened databases.
      getter default_pool : Arrow::MemoryPool?

      # Creates a new `LocalDriver`, optionally pinned to an existing `session`
      # and/or `Arrow::MemoryPool`.
      def initialize(
        session : QueryFlow::Session? = nil,
        pool : Arrow::MemoryPool? = nil,
      )
        @default_session = session
        @default_pool = pool
      end

      # Allocates an uninitialized `LocalDatabase` handle.
      def new_database : LocalDatabase
        LocalDatabase.new(session: @default_session, pool: @default_pool)
      end

      # Allocates, configures with `options`, initializes, and returns a `LocalDatabase`.
      def open(options : Hash(String, String) = {} of String => String) : LocalDatabase
        db = LocalDatabase.new(session: @default_session, pool: @default_pool)
        options.each { |k, v| db.set_option(k, v) }
        db.init!
        db
      end
    end

    # ADBC database handle wrapping a `QueryFlow::Session`.
    class LocalDatabase < Arrow::ADBC::Database
      # Key-value ADBC options configured on this database handle.
      getter options : Hash(String, String)

      @mutex = Sync::Mutex.new
      @session : QueryFlow::Session?
      @owns_session : Bool
      @pool : Arrow::MemoryPool
      @initialized = Atomic(Bool).new(false)
      @closed = Atomic(Bool).new(false)
      @ingested_tables = [] of {String, MemoryTable}

      # Creates a new `LocalDatabase` optionally bound to an existing `session`
      # and/or `Arrow::MemoryPool`. Call `#init!` (or `#connect`) before executing queries.
      def initialize(
        session : QueryFlow::Session? = nil,
        pool : Arrow::MemoryPool? = nil,
      )
        @session = session
        @owns_session = session.nil?
        @pool = pool || session.try(&.memory_pool) || Arrow::MemoryPool.default
        @options = {} of String => String
      end

      # Returns the underlying `QueryFlow::Session`, initializing the database if needed.
      def session : QueryFlow::Session
        ensure_initialized!
        @session.not_nil!
      end

      # Returns the `Arrow::MemoryPool` used for allocations on this database.
      def memory_pool : Arrow::MemoryPool
        if s = @session
          s.memory_pool
        else
          @pool
        end
      end

      # Sets a string database option (such as `"uri"`) prior to initialization.
      def set_option(key : String, value : String) : Nil
        @mutex.synchronize do
          raise Arrow::ADBC::Error.new(Arrow::ADBC::StatusCode::INVALID_STATE, "Database is closed") if @closed.get
          @options[key] = value
        end
      end

      # Returns the value configured for `key`, or `nil` if unset.
      # Returns the current value of statement option `key`, or `nil` if unset.
      def get_option(key : String) : String?
        @mutex.synchronize { @options[key]? }
      end

      # Finalizes database options and attaches to or creates a `QueryFlow::Session`.
      def init! : Nil
        @mutex.synchronize do
          raise Arrow::ADBC::Error.new(Arrow::ADBC::StatusCode::INVALID_STATE, "Database is closed") if @closed.get
          return if @initialized.get

          if @session.nil?
            if uri = @options[Arrow::ADBC::Options::URI]?
              if registered = LocalDriver.lookup_session(uri)
                @session = registered
                @owns_session = false
              elsif uri.empty? || uri == ":memory:" || uri == "queryflow://memory" || uri == "queryflow://"
                @session = LocalDriver.embedded_session(@pool)
                @owns_session = true
              else
                raise Arrow::ADBC::Error.new(Arrow::ADBC::StatusCode::NOT_FOUND, "No registered QueryFlow session for URI #{uri.inspect}")
              end
            else
              @session = LocalDriver.embedded_session(@pool)
              @owns_session = true
            end
          end

          @initialized.set(true)
        end
      end

      # Opens a new `LocalConnection` against this database with optional `options`.
      def connect(options : Hash(String, String) = {} of String => String) : LocalConnection
        ensure_initialized!
        conn = LocalConnection.new(self)
        options.each { |k, v| conn.set_option(k, v) }
        conn
      end

      protected def track_ingested(full_name : String, table : MemoryTable) : Nil
        @mutex.synchronize do
          @ingested_tables.reject! { |(n, _)| n == full_name }
          @ingested_tables << {full_name, table}
        end
      end

      protected def untrack_ingested(full_name : String) : Nil
        @mutex.synchronize do
          @ingested_tables.reject! { |(n, _)| n == full_name }
        end
      end

      # Deregisters and releases all `MemoryTable`s created via ADBC bulk ingestion.
      def release_ingested : Nil
        entries = @mutex.synchronize do
          list = @ingested_tables.dup
          @ingested_tables.clear
          list
        end
        if s = @session
          entries.each do |(name, tbl)|
            removed = s.deregister_table(name, release_memory: true)
            tbl.release unless removed.same?(tbl)
          end
        else
          entries.each { |(_, tbl)| tbl.release }
        end
      end

      # Closes the database, releasing all owned in-memory tables if this handle
      # created its own `QueryFlow::Session`.
      def close : Nil
        return if @closed.swap(true)

        if @owns_session
          if s = @session
            s.catalog_names.each do |cat_name|
              cat = s.catalog?(cat_name)
              next unless cat
              cat.schema_names.each do |sch_name|
                sch = cat.schema?(sch_name)
                next unless sch
                sch.table_names.each do |tbl_name|
                  provider = sch.table?(tbl_name)
                  if provider.is_a?(MemoryTable)
                    sch.deregister_table(tbl_name) rescue nil
                    provider.release
                  end
                end
              end
            end
          end
          @mutex.synchronize { @ingested_tables.clear }
        end
      end

      # Returns `true` if `#close` has been called on this database handle.
      def closed? : Bool
        @closed.get
      end

      private def ensure_initialized! : Nil
        init! unless @initialized.get
        raise Arrow::ADBC::Error.new(Arrow::ADBC::StatusCode::INVALID_STATE, "Database is closed") if @closed.get
      end
    end

    # ADBC connection handle operating against a `LocalDatabase`'s `QueryFlow::Session`.
    class LocalConnection < Arrow::ADBC::Connection
      # Parent `LocalDatabase` owning this connection.
      getter database : LocalDatabase

      @mutex = Sync::RWLock.new
      @options = {} of String => String
      @autocommit = true
      @read_only = false
      @current_catalog : String? = nil
      @current_db_schema : String? = nil
      @closed = Atomic(Bool).new(false)

      # Creates a new ADBC connection bound to `database`.
      def initialize(@database : LocalDatabase)
        @current_catalog = @database.session.default_catalog_name
        @current_db_schema = @database.session.default_schema_name
      end

      # Returns the underlying `QueryFlow::Session` after verifying the connection is open.
      def session : QueryFlow::Session
        ensure_open!
        @database.session
      end

      # Returns the `Arrow::MemoryPool` associated with the parent database.
      def memory_pool : Arrow::MemoryPool
        @database.memory_pool
      end

      # Returns `true` when autocommit mode is enabled on this connection.
      def autocommit? : Bool
        @mutex.read { @autocommit }
      end

      # Returns `true` when the connection is configured as read-only.
      def read_only? : Bool
        @mutex.read { @read_only }
      end

      # Returns the active default catalog name for unqualified table lookups.
      def current_catalog : String
        @mutex.read { @current_catalog || @database.session.default_catalog_name }
      end

      # Returns the active default schema name for unqualified table lookups.
      def current_db_schema : String
        @mutex.read { @current_db_schema || @database.session.default_schema_name }
      end

      def set_option(key : String, value : String) : Nil
        ensure_open!
        @mutex.write do
          case key
          when Arrow::ADBC::Options::CONNECTION_AUTOCOMMIT
            @autocommit = parse_bool_option(key, value)
          when Arrow::ADBC::Options::CONNECTION_READ_ONLY
            @read_only = parse_bool_option(key, value)
          when Arrow::ADBC::Options::CONNECTION_CURRENT_CATALOG
            @current_catalog = value
          when Arrow::ADBC::Options::CONNECTION_CURRENT_DB_SCHEMA
            @current_db_schema = value
          end
          @options[key] = value
        end
      end

      # Returns the current value of connection option `key`, or `nil` if unset.
      def get_option(key : String) : String?
        @mutex.read do
          case key
          when Arrow::ADBC::Options::CONNECTION_AUTOCOMMIT
            @autocommit ? Arrow::ADBC::Options::OPTION_VALUE_ENABLED : Arrow::ADBC::Options::OPTION_VALUE_DISABLED
          when Arrow::ADBC::Options::CONNECTION_READ_ONLY
            @read_only ? Arrow::ADBC::Options::OPTION_VALUE_ENABLED : Arrow::ADBC::Options::OPTION_VALUE_DISABLED
          when Arrow::ADBC::Options::CONNECTION_CURRENT_CATALOG
            @current_catalog
          when Arrow::ADBC::Options::CONNECTION_CURRENT_DB_SCHEMA
            @current_db_schema
          else
            @options[key]?
          end
        end
      end

      # Creates a new `LocalStatement` bound to this connection.
      def new_statement : LocalStatement
        ensure_open!
        LocalStatement.new(self)
      end

      # Returns driver and vendor metadata as an Arrow `BatchStream` per ADBC 1.1.0.
      def get_info(info_codes : Array(UInt32)? = nil) : Arrow::BatchStream
        ensure_open!
        info_map = {
          Arrow::ADBC::InfoCode::VENDOR_NAME          => "QueryFlow",
          Arrow::ADBC::InfoCode::VENDOR_VERSION       => QueryFlow::VERSION,
          Arrow::ADBC::InfoCode::VENDOR_ARROW_VERSION => "15.0.0",
          Arrow::ADBC::InfoCode::VENDOR_SQL           => "true",
          Arrow::ADBC::InfoCode::VENDOR_SUBSTRAIT     => "true",
          Arrow::ADBC::InfoCode::DRIVER_NAME          => "queryflow-adbc-local",
          Arrow::ADBC::InfoCode::DRIVER_VERSION       => Arrow::ADBC::VERSION,
          Arrow::ADBC::InfoCode::DRIVER_ARROW_VERSION => "15.0.0",
          Arrow::ADBC::InfoCode::DRIVER_ADBC_VERSION  => Arrow::ADBC::ADBC_VERSION_1_1_0.to_s,
        }
        Arrow::ADBC::MetadataCodec.build_info_stream(info_map, info_codes, memory_pool)
      end

      # Introspects catalogs, schemas, tables, and columns registered on the session.
      def get_objects(
        depth : Arrow::ADBC::ObjectDepth = Arrow::ADBC::ObjectDepth::All,
        catalog : String? = nil,
        db_schema : String? = nil,
        table_name : String? = nil,
        table_types : Array(String)? = nil,
        column_name : String? = nil,
      ) : Arrow::BatchStream
        ensure_open!
        sess = @database.session
        cat_objects = [] of Arrow::ADBC::CatalogObject

        sess.catalog_names.sort!.each do |cat_name|
          if pat = catalog
            next unless Arrow::ADBC::SqlUtils.sql_like_match?(cat_name, pat)
          end
          if depth.catalogs?
            cat_objects << Arrow::ADBC::CatalogObject.new(cat_name, nil)
            next
          end

          cat_provider = sess.catalog?(cat_name)
          next unless cat_provider

          sch_objects = [] of Arrow::ADBC::SchemaObject
          cat_provider.schema_names.sort!.each do |sch_name|
            if pat = db_schema
              next unless Arrow::ADBC::SqlUtils.sql_like_match?(sch_name, pat)
            end
            if depth.db_schemas?
              sch_objects << Arrow::ADBC::SchemaObject.new(sch_name, nil)
              next
            end

            sch_provider = cat_provider.schema?(sch_name)
            next unless sch_provider

            tbl_objects = [] of Arrow::ADBC::TableObject
            sch_provider.table_names.sort!.each do |tname|
              if pat = table_name
                next unless Arrow::ADBC::SqlUtils.sql_like_match?(tname, pat)
              end
              provider = sch_provider.table?(tname)
              next unless provider

              ttype = provider.boundedness.unbounded? ? "STREAM" : "TABLE"
              if types = table_types
                if !types.empty? && !types.includes?(ttype)
                  next
                end
              end

              if depth.tables?
                tbl_objects << Arrow::ADBC::TableObject.new(tname, ttype, nil)
                next
              end

              col_objects = [] of Arrow::ADBC::ColumnObject
              provider.schema.fields.each_with_index do |field, idx|
                if pat = column_name
                  next unless Arrow::ADBC::SqlUtils.sql_like_match?(field.name, pat)
                end
                col_objects << Arrow::ADBC::ColumnObject.new(
                  name: field.name,
                  ordinal_position: idx + 1,
                  xdbc_type_name: field.data_type.to_s,
                  remarks: nil,
                )
              end
              tbl_objects << Arrow::ADBC::TableObject.new(tname, ttype, col_objects)
            end

            sch_objects << Arrow::ADBC::SchemaObject.new(sch_name, tbl_objects)
          end

          cat_objects << Arrow::ADBC::CatalogObject.new(cat_name, sch_objects)
        end

        Arrow::ADBC::MetadataCodec.build_objects_stream(cat_objects, memory_pool)
      end

      # Returns supported ADBC table types (`"TABLE"`, `"STREAM"`, `"VIEW"`).
      def get_table_types : Arrow::BatchStream
        ensure_open!
        Arrow::ADBC::MetadataCodec.build_table_types_stream(["TABLE", "STREAM", "VIEW"], memory_pool)
      end

      # Looks up and returns the `Arrow::Schema` for the specified table.
      def get_table_schema(catalog : String?, db_schema : String?, table_name : String) : Arrow::Schema
        ensure_open!
        sess = @database.session
        cat_name = (catalog && !catalog.empty?) ? catalog : current_catalog
        sch_name = (db_schema && !db_schema.empty?) ? db_schema : current_db_schema

        cat = sess.catalog?(cat_name) || raise Arrow::ADBC::Error.new(Arrow::ADBC::StatusCode::NOT_FOUND, "Catalog #{cat_name.inspect} not found")
        sch = cat.schema?(sch_name) || raise Arrow::ADBC::Error.new(Arrow::ADBC::StatusCode::NOT_FOUND, "Schema #{sch_name.inspect} not found in catalog #{cat_name.inspect}")
        tbl = sch.table?(table_name) || raise Arrow::ADBC::Error.new(Arrow::ADBC::StatusCode::NOT_FOUND, "Table #{table_name.inspect} not found in #{cat_name}.#{sch_name}")
        tbl.schema
      end

      def close : Nil
        @closed.set(true)
      end

      # Returns `true` if this connection has been closed.
      def closed? : Bool
        @closed.get
      end

      private def ensure_open! : Nil
        raise Arrow::ADBC::Error.new(Arrow::ADBC::StatusCode::INVALID_STATE, "Connection is closed") if @closed.get || @database.closed?
      end

      private def parse_bool_option(key : String, value : String) : Bool
        case value.strip.downcase
        when "true", "1", "yes" then true
        when "false", "0", "no" then false
        else
          raise Arrow::ADBC::Error.new(Arrow::ADBC::StatusCode::INVALID_ARGUMENT, "Invalid boolean value #{value.inspect} for option #{key.inspect}")
        end
      end
    end

    # ADBC statement handle backed by an embedded `QueryFlow::Session`.
    class LocalStatement < Arrow::ADBC::Statement
      # Parent `LocalConnection` on which this statement executes.
      getter connection : LocalConnection

      @mutex = Sync::Mutex.new
      @options = {} of String => String
      @sql_query : String? = nil
      @prepared = false
      @prepared_plan : LogicalPlan? = nil
      @prepared_schema : Arrow::Schema? = nil
      @param_count = 0
      @bound_batch : Arrow::RecordBatch? = nil
      @bound_stream : Arrow::BatchStream? = nil
      @closed = Atomic(Bool).new(false)

      # Creates a new ADBC statement handle bound to `connection`.
      def initialize(@connection : LocalConnection)
      end

      # Returns the `Arrow::MemoryPool` associated with `#connection`.
      def memory_pool : Arrow::MemoryPool
        @connection.memory_pool
      end

      # Returns the currently assigned SQL query string, or `nil` if none is set.
      def sql_query : String?
        @mutex.synchronize { @sql_query }
      end

      def sql_query=(sql : String) : Nil
        ensure_open!
        @mutex.synchronize do
          @sql_query = sql
          @prepared = false
          @prepared_plan = nil
          @prepared_schema = nil
          @param_count = 0
        end
      end

      def set_option(key : String, value : String) : Nil
        ensure_open!
        if key == Arrow::ADBC::Options::INGEST_MODE
          Arrow::ADBC::IngestMode.parse(value)
        end
        @mutex.synchronize { @options[key] = value }
      end

      # Returns the current value of statement option `key`, or `nil` if unset.
      def get_option(key : String) : String?
        @mutex.synchronize { @options[key]? }
      end

      # Compiles the current SQL query and returns its output `Arrow::Schema`.
      def prepare : Arrow::Schema?
        ensure_open!
        sql = @mutex.synchronize { @sql_query }
        raise Arrow::ADBC::Error.new(Arrow::ADBC::StatusCode::INVALID_STATE, "No SQL query set on statement") unless sql

        sess = @connection.session
        pcount = Arrow::ADBC::SqlUtils.count_placeholders(sql)
        plan : LogicalPlan? = nil
        schema : Arrow::Schema

        begin
          if pcount == 0
            p = sess.sql(sql).build
            plan = p
            schema = p.schema
          else
            probe_sql = Arrow::ADBC::SqlUtils.substitute_literals(sql, Array(String).new(pcount, "NULL"))
            schema = sess.sql(probe_sql).build.schema
          end
        rescue ex
          raise Arrow::ADBC::Error.from_exception(ex)
        end

        @mutex.synchronize do
          @prepared = true
          @prepared_plan = plan
          @prepared_schema = schema
          @param_count = pcount
        end
        schema
      end

      # Returns the parameter `Arrow::Schema` inferred from SQL placeholders (`$1`, `?`).
      def parameter_schema : Arrow::Schema
        ensure_open!
        pcount = @mutex.synchronize do
          if @prepared
            @param_count
          elsif sql = @sql_query
            Arrow::ADBC::SqlUtils.count_placeholders(sql)
          else
            0
          end
        end
        fields = Array(Arrow::Field).new(pcount) do |i|
          Arrow::Field.new("$#{i + 1}", Arrow::DataType.utf8_view, nullable: true)
        end
        Arrow::Schema.new(fields)
      end

      # Binds a single `Arrow::RecordBatch` as query parameters or bulk-ingest input.
      def bind(batch : Arrow::RecordBatch) : Nil
        ensure_open!
        retained = batch.retain
        old_batch : Arrow::RecordBatch? = nil
        old_stream : Arrow::BatchStream? = nil
        @mutex.synchronize do
          old_batch = @bound_batch
          old_stream = @bound_stream
          @bound_batch = retained
          @bound_stream = nil
        end
        old_batch.try(&.release)
        old_stream.try(&.close)
      end

      # Binds an `Arrow::BatchStream` for streaming bulk ingestion.
      def bind_stream(stream : Arrow::BatchStream) : Nil
        ensure_open!
        old_batch : Arrow::RecordBatch? = nil
        old_stream : Arrow::BatchStream? = nil
        @mutex.synchronize do
          old_batch = @bound_batch
          old_stream = @bound_stream
          @bound_batch = nil
          @bound_stream = stream
        end
        old_batch.try(&.release)
        old_stream.try(&.close)
      end

      # Executes the configured SQL query (or bulk ingest) and returns an
      # `Arrow::ADBC::ExecuteResult` streaming `Arrow::RecordBatch`es.
      def execute_query : Arrow::ADBC::ExecuteResult
        ensure_open!
        target_table, sql, bound_batch, prepared_plan, param_count, prepared = @mutex.synchronize do
          {
            @options[Arrow::ADBC::Options::INGEST_TARGET_TABLE]?,
            @sql_query,
            @bound_batch.try(&.retain),
            @prepared ? @prepared_plan : nil,
            @param_count,
            @prepared,
          }
        end

        if target_table && !target_table.empty? && sql.nil?
          bound_batch.try(&.release)
          rows = execute_ingest(target_table)
          empty_schema = Arrow::Schema.new([] of Arrow::Field)
          return Arrow::ADBC::ExecuteResult.new(Arrow::SingleBatchStream.new(empty_schema, nil), rows)
        end

        unless sql
          bound_batch.try(&.release)
          raise Arrow::ADBC::Error.new(Arrow::ADBC::StatusCode::INVALID_STATE, "No SQL query or ingest target set on statement")
        end

        sess = @connection.session

        begin
          stream = if p = prepared_plan
                     sess.execute_stream(p)
                   elsif bb = bound_batch
                     has_placeholders = prepared ? (param_count > 0) : (Arrow::ADBC::SqlUtils.count_placeholders(sql) > 0)
                     effective_sql = has_placeholders ? Arrow::ADBC::SqlUtils.substitute_parameters(sql, bb, 0) : sql
                     sess.execute_sql_stream(effective_sql)
                   else
                     sess.execute_sql_stream(sql)
                   end
          Arrow::ADBC::ExecuteResult.new(stream, -1_i64)
        rescue ex
          raise Arrow::ADBC::Error.from_exception(ex)
        ensure
          bound_batch.try(&.release)
        end
      end

      # Executes a DML or bulk-ingestion statement and returns the affected row count.
      def execute_update : Int64
        ensure_open!
        target_table, sql = @mutex.synchronize do
          {@options[Arrow::ADBC::Options::INGEST_TARGET_TABLE]?, @sql_query}
        end
        if target_table && !target_table.empty?
          return execute_ingest(target_table)
        end

        raise Arrow::ADBC::Error.new(Arrow::ADBC::StatusCode::INVALID_STATE, "No SQL query or ingest target set on statement") unless sql

        res = execute_query
        rows = 0_i64
        res.each_batch do |b|
          begin
            if b.row_count == 1 && b.column_count == 1 && b[0].is_a?(Arrow::Int64Array)
              rows += b[0].as(Arrow::Int64Array)[0] || 0_i64
            else
              rows += b.row_count.to_i64
            end
          ensure
            b.release
          end
        end
        rows
      end

      # Returns the output `Arrow::Schema` of the statement without executing it.
      def execute_schema : Arrow::Schema
        prepare || raise Arrow::ADBC::Error.new(Arrow::ADBC::StatusCode::INTERNAL, "Failed to infer statement schema")
      end

      def close : Nil
        old_batch : Arrow::RecordBatch? = nil
        old_stream : Arrow::BatchStream? = nil
        @mutex.synchronize do
          return if @closed.swap(true)
          old_batch = @bound_batch
          old_stream = @bound_stream
          @bound_batch = nil
          @bound_stream = nil
          @prepared_plan = nil
          @prepared_schema = nil
        end
        old_batch.try(&.release)
        old_stream.try(&.close)
      end

      private def ensure_open! : Nil
        raise Arrow::ADBC::Error.new(Arrow::ADBC::StatusCode::INVALID_STATE, "Statement is closed") if @closed.get || @connection.closed?
      end

      private def execute_ingest(target_table : String) : Int64
        raise Arrow::ADBC::Error.new(Arrow::ADBC::StatusCode::UNAUTHORIZED, "Connection is read-only") if @connection.read_only?

        mode_str, target_cat, target_sch, bound_batch, bound_stream = @mutex.synchronize do
          b = @bound_batch
          st = @bound_stream
          @bound_batch = nil
          @bound_stream = nil
          {
            @options[Arrow::ADBC::Options::INGEST_MODE]? || Arrow::ADBC::Options::INGEST_MODE_CREATE,
            @options[Arrow::ADBC::Options::INGEST_TARGET_CATALOG]?,
            @options[Arrow::ADBC::Options::INGEST_TARGET_DB_SCHEMA]?,
            b,
            st,
          }
        end

        mode = Arrow::ADBC::IngestMode.parse(mode_str)
        schema : Arrow::Schema
        batches = [] of Arrow::RecordBatch

        begin
          if b = bound_batch
            schema = b.schema
            batches << b
          elsif st = bound_stream
            schema = st.schema
            batches = st.collect_batches
          else
            raise Arrow::ADBC::Error.new(Arrow::ADBC::StatusCode::INVALID_STATE, "No RecordBatch or BatchStream bound for ingestion into #{target_table.inspect}")
          end

          sess = @connection.session
          cat_name = (target_cat && !target_cat.empty?) ? target_cat : @connection.current_catalog
          sch_name = (target_sch && !target_sch.empty?) ? target_sch : @connection.current_db_schema
          full_name = Arrow::ADBC::SqlUtils.format_table_ref(cat_name, sch_name, target_table)

          cat = sess.catalog?(cat_name) || raise Arrow::ADBC::Error.new(Arrow::ADBC::StatusCode::NOT_FOUND, "Catalog #{cat_name.inspect} not found")
          sch = cat.schema?(sch_name) || raise Arrow::ADBC::Error.new(Arrow::ADBC::StatusCode::NOT_FOUND, "Schema #{sch_name.inspect} not found in catalog #{cat_name.inspect}")
          existing = sch.table?(target_table)

          total_rows = batches.sum(&.row_count).to_i64

          case mode
          when .create?
            if existing
              raise Arrow::ADBC::Error.new(Arrow::ADBC::StatusCode::ALREADY_EXISTS, "Table #{full_name.inspect} already exists")
            end
            tbl = MemoryTable.new(schema, batches.dup)
            batches.clear
            sch.register_table(target_table, tbl)
            sess.clear_sql_plan_cache
            @connection.database.track_ingested(full_name, tbl)
            total_rows
          when .append?
            unless existing
              raise Arrow::ADBC::Error.new(Arrow::ADBC::StatusCode::NOT_FOUND, "Table #{full_name.inspect} does not exist for append")
            end
            inserted = existing.insert_batches(batches, @connection.memory_pool)
            batches.each(&.release)
            batches.clear
            inserted
          when .replace?
            if existing
              sess.deregister_table(full_name, release_memory: true)
              @connection.database.untrack_ingested(full_name)
            end
            tbl = MemoryTable.new(schema, batches.dup)
            batches.clear
            sch.register_table(target_table, tbl)
            sess.clear_sql_plan_cache
            @connection.database.track_ingested(full_name, tbl)
            total_rows
          when .create_append?
            if existing
              inserted = existing.insert_batches(batches, @connection.memory_pool)
              batches.each(&.release)
              batches.clear
              inserted
            else
              tbl = MemoryTable.new(schema, batches.dup)
              batches.clear
              sch.register_table(target_table, tbl)
              sess.clear_sql_plan_cache
              @connection.database.track_ingested(full_name, tbl)
              total_rows
            end
          else
            raise Arrow::ADBC::Error.new(Arrow::ADBC::StatusCode::INVALID_ARGUMENT, "Unsupported ingest mode: #{mode}")
          end
        rescue ex
          batches.each(&.release)
          raise Arrow::ADBC::Error.from_exception(ex)
        end
      end
    end
  end

  # Shorthand alias for `QueryFlow::ADBC`.
  alias Adbc = ADBC
end

# Register the embedded QueryFlow local ADBC driver with the pluggable C ABI bridge.
Arrow::ADBC::AdbcDriverBridge.register_driver("local") { QueryFlow::ADBC::LocalDatabase.new }
Arrow::ADBC::AdbcDriverBridge.register_driver("queryflow") { QueryFlow::ADBC::LocalDatabase.new }
