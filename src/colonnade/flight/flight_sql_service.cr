require "sync"
require "arrow-flight-sql"
require "colonnade-engine"

module Colonnade
  module Flight
    # `Arrow::Flight::FlightService` implementing the Apache Arrow Flight SQL protocol
    # backed by a `Colonnade::Session`.
    #
    # - `GetFlightInfo`: Unpacks `CommandStatementQuery`, `CommandPreparedStatementQuery`,
    #   `CommandGetCatalogs`, `CommandGetDbSchemas`, `CommandGetTables`,
    #   `CommandGetTableTypes`, and `CommandGetSqlInfo` (with fallback for raw SQL/PATH).
    # - `DoGet`: Executes ad-hoc & prepared SQL statements and metadata queries,
    #   streaming Arrow IPC RecordBatches with cancellation tracking and fast-path
    #   cached schema headers.
    # - `DoPut`: Binds prepared statement parameters or ingests tables via `MemoryTable`.
    # - `DoAction`: Thread-safe `CreatePreparedStatement`, `ClosePreparedStatement`,
    #   `CancelQuery`, `CancelFlightInfo`, `"health"`, and custom actions.
    #
    # ```
    # require "colonnade"
    #
    # session = Colonnade::Session.new
    # service = Colonnade::Flight::FlightSqlService.new(
    #   session,
    #   location_uri: "grpc://127.0.0.1:8815",
    # )
    # server = Arrow::Flight::Server.new(service, host: "127.0.0.1", port: 0)
    # server.start
    # server.stop
    # ```
    class FlightSqlService
      include Arrow::Flight::FlightService
      include Arrow::Flight::FastInlineDoGetService

      # Default idle time-to-live for cached prepared statements (`15.minutes`).
      DEFAULT_PREPARED_TTL = 15.minutes
      # Default maximum number of prepared statements retained before LRU eviction (`1024`).
      DEFAULT_MAX_PREPARED_STATEMENTS = 1024
      private PREPARED_TYPE_URL_BYTES         = Arrow::FlightSql::TYPE_URL_COMMAND_PREPARED_STATEMENT_QUERY.to_slice

      private class PreparedEntry
        getter handle_id : Int64
        getter handle_str : String
        getter sql : String
        property plan : LogicalPlan?
        property phys_plan : ExecutionPlan?
        property? bounded_phys : Bool
        property schema : Arrow::Schema
        property encoded_schema : Bytes
        property encoded_schema_header : Bytes
        getter param_count : Int32
        property last_accessed : Time::Instant
        property bound_params : Arrow::RecordBatch?
        property prev : PreparedEntry? = nil
        property next : PreparedEntry? = nil

        def initialize(
          @handle_id : Int64,
          @handle_str : String,
          @sql : String,
          @plan : LogicalPlan?,
          @phys_plan : ExecutionPlan?,
          @schema : Arrow::Schema,
          @param_count : Int32 = 0,
          @last_accessed : Time::Instant = Time.instant,
          @bound_params : Arrow::RecordBatch? = nil,
          encoded_schema : Bytes? = nil,
          encoded_schema_header : Bytes? = nil,
        )
          @bounded_phys = !@phys_plan.nil? && @phys_plan.not_nil!.boundedness.bounded?
          @encoded_schema = encoded_schema || Arrow::Flight::WireCodec.encode_schema(@schema)
          @encoded_schema_header = encoded_schema_header || Arrow::Flight::WireCodec.encode_flight_schema_header(@schema)
        end

        def bind(batch : Arrow::RecordBatch?) : Nil
          if old = @bound_params
            old.release
          end
          @bound_params = batch
          @last_accessed = Time.instant
        end

        def update_plan(new_plan : LogicalPlan, new_phys : ExecutionPlan) : Nil
          @plan = new_plan
          @phys_plan = new_phys
          @bounded_phys = new_phys.boundedness.bounded?
          @schema = new_plan.schema
          @encoded_schema = Arrow::Flight::WireCodec.encode_schema(@schema)
          @encoded_schema_header = Arrow::Flight::WireCodec.encode_flight_schema_header(@schema)
        end

        def release : Nil
          if b = @bound_params
            @bound_params = nil
            b.release
          end
        end
      end

      # Underlying `Colonnade::Session` used to plan and execute Flight SQL queries.
      getter session : Session
      # Advertised Flight endpoint location URI (for example `"grpc://127.0.0.1:8815"`).
      getter location_uri : String
      # Server product name reported in `CommandGetSqlInfo` responses.
      getter server_name : String
      # Server version string reported in `CommandGetSqlInfo` responses.
      getter server_version : String
      # Idle time-to-live after which unused prepared statements are evicted.
      getter prepared_ttl : Time::Span
      # Maximum number of live prepared statements cached simultaneously.
      getter max_prepared_statements : Int32

      @mutex = Sync::Mutex.new
      @prepared = {} of String => PreparedEntry
      @prepared_by_id = {} of Int64 => PreparedEntry
      @prep_head : PreparedEntry? = nil
      @prep_tail : PreparedEntry? = nil
      @pending_adhoc = {} of String => {LogicalPlan, Bytes}
      @next_handle_id = Atomic(Int64).new(0_i64)
      @extra_catalogs = [] of String
      @ingested_tables = [] of MemoryTable
      @actions = {} of String => Proc(Bytes, Array(Arrow::Flight::ActionResult))
      @active_queries = {} of String => Array(CancellationToken)

      # Creates a Flight SQL service backed by `session` with configurable
      # prepared-statement TTL and LRU capacity.
      def initialize(
        @session : Session,
        @location_uri : String = "grpc://127.0.0.1:8815",
        @server_name : String = "Colonnade",
        @server_version : String = Colonnade::VERSION,
        extra_catalogs : Array(String) = [] of String,
        @prepared_ttl : Time::Span = DEFAULT_PREPARED_TTL,
        @max_prepared_statements : Int32 = DEFAULT_MAX_PREPARED_STATEMENTS,
      )
        @extra_catalogs = extra_catalogs.dup
      end

      # Evicts expired prepared statements and returns the number of active handles.
      def prepared_statement_count : Int32
        evicted, count = @mutex.synchronize do
          ev = evict_expired_locked
          {ev, @prepared.size}
        end
        evicted.each(&.release)
        count
      end

      # Evicts all prepared statements past `@prepared_ttl` and returns the count evicted.
      def evict_expired_prepared_statements : Int32
        evicted = @mutex.synchronize { evict_expired_locked }
        evicted.each(&.release)
        evicted.size
      end

      # Returns the number of currently executing tracked Flight SQL queries.
      def active_query_count : Int32
        @mutex.synchronize { @active_queries.values.sum(&.size) }
      end

      # Registers a custom `DoAction` handler for action `type`.
      def register_action(type : String, &block : Bytes -> Array(Arrow::Flight::ActionResult)) : Nil
        @mutex.synchronize { @actions[type] = block }
      end

      # Advertises an additional catalog `name` in `CommandGetCatalogs` metadata responses.
      def register_catalog_name(name : String) : Nil
        @mutex.synchronize do
          @extra_catalogs << name unless @extra_catalogs.includes?(name)
        end
      end

      # Handles Flight SQL `GetFlightInfo` commands as well as raw SQL `CMD` and table `PATH` descriptors.
      def get_flight_info(descriptor : Arrow::Flight::FlightDescriptor) : Arrow::Flight::FlightInfo
        case descriptor.type
        when .cmd?
          if any = Arrow::FlightSql::ProtobufAny.unpack?(descriptor.cmd)
            if any.type_url.starts_with?(Arrow::FlightSql::FLIGHT_SQL_TYPE_URL_PREFIX)
              return flight_sql_get_flight_info(descriptor, any)
            end
          end

          raw_sql = String.new(descriptor.cmd)
          plan = @session.sql(raw_sql).build
          schema_bytes = Arrow::Flight::WireCodec.encode_schema(plan.schema)
          ep = Arrow::Flight::FlightEndpoint.new(
            Arrow::Flight::Ticket.new("sql:#{raw_sql}".to_slice),
            [Arrow::Flight::Location.new(@location_uri)],
          )
          Arrow::Flight::FlightInfo.new(schema_bytes, descriptor, [ep])
        when .path?
          table_name = descriptor.path.join(".")
          plan = @session.table(table_name).build
          schema_bytes = Arrow::Flight::WireCodec.encode_schema(plan.schema)
          ep = Arrow::Flight::FlightEndpoint.new(
            Arrow::Flight::Ticket.new("table:#{table_name}".to_slice),
            [Arrow::Flight::Location.new(@location_uri)],
          )
          Arrow::Flight::FlightInfo.new(schema_bytes, descriptor, [ep])
        else
          raise Error.new("FlightDescriptor must specify CMD or PATH")
        end
      end

      # Lists `FlightInfo` entries for tables in the session's default schema.
      def list_flights(criteria : Arrow::Flight::Criteria) : Array(Arrow::Flight::FlightInfo)
        default_sch = @session.default_catalog.schema?(@session.default_schema_name)
        return [] of Arrow::Flight::FlightInfo unless default_sch

        default_sch.table_names.sort!.map do |tname|
          get_flight_info(Arrow::Flight::FlightDescriptor.for_path([tname]))
        end
      end

      # Executes a Flight SQL or raw SQL/table ticket and returns a `RecordBatchStream`.
      def do_get(ticket : Arrow::Flight::Ticket) : RecordBatchStream
        raw_bytes = ticket.ticket
        if val_bytes = Arrow::FlightSql::ProtobufAny.unpack_matching_bytes?(raw_bytes, PREPARED_TYPE_URL_BYTES)
          cmd = Arrow::FlightSql::CommandPreparedStatementQuery.from_protobuf(val_bytes)
          return execute_prepared_do_get(cmd.prepared_statement_handle, raw_bytes)
        end

        if any = Arrow::FlightSql::ProtobufAny.unpack?(raw_bytes)
          if any.type_url.starts_with?(Arrow::FlightSql::FLIGHT_SQL_TYPE_URL_PREFIX)
            return flight_sql_do_get(any, raw_bytes)
          end
        end

        ticket_key = raw_bytes.hexstring
        raw = String.new(raw_bytes)
        plan = if raw.starts_with?("sql:")
                 @session.sql(raw.lchop("sql:"))
               elsif raw.starts_with?("table:")
                 @session.table(raw.lchop("table:"))
               else
                 @session.sql(raw)
               end
        execute_tracked_query(ticket_key, plan.build)
      end

      # Returns `true` when `ticket_proto` targets a cached bounded prepared statement
      # eligible for the Flight server's inline zero-fiber `DoGet` fast path.
      def fast_inline_bounded_ticket?(ticket_proto : Bytes) : Bool
        ticket = Arrow::Flight::Ticket.from_proto(ticket_proto)
        val_bytes = Arrow::FlightSql::ProtobufAny.unpack_matching_bytes?(ticket.ticket, PREPARED_TYPE_URL_BYTES)
        return false unless val_bytes
        cmd = Arrow::FlightSql::CommandPreparedStatementQuery.from_protobuf(val_bytes)
        handle = cmd.prepared_statement_handle
        if id = parse_qps_handle_id(handle)
          @mutex.synchronize do
            entry = @prepared_by_id[id]?
            !entry.nil? && entry.bounded_phys?
          end
        else
          handle_str = String.new(handle)
          @mutex.synchronize do
            entry = @prepared[handle_str]?
            !entry.nil? && entry.bounded_phys?
          end
        end
      rescue
        false
      end

      # Binds prepared statement parameters or ingests table batches into a `MemoryTable`.
      def do_put(
        descriptor : Arrow::Flight::FlightDescriptor,
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
      ) : Arrow::Flight::PutResult
        if descriptor.type.cmd?
          if any = Arrow::FlightSql::ProtobufAny.unpack?(descriptor.cmd)
            if any.type_url == Arrow::FlightSql::TYPE_URL_COMMAND_PREPARED_STATEMENT_QUERY
              cmd = Arrow::FlightSql::CommandPreparedStatementQuery.from_protobuf(any.value)
              param_batch : Arrow::RecordBatch? = nil
              batches.each do |b|
                if param_batch.nil? && b.row_count > 0
                  param_batch = b
                else
                  b.release
                end
              end

              begin
                entry = lookup_prepared!(cmd.prepared_statement_handle)
                if pb = param_batch
                  effective_sql = substitute_parameters(entry.sql, pb)
                  new_plan = @session.sql(effective_sql).build
                  new_phys = build_executable_physical_plan(new_plan)
                  @mutex.synchronize do
                    entry.bind(pb)
                    entry.update_plan(new_plan, new_phys)
                  end
                  param_batch = nil
                end
              ensure
                param_batch.try(&.release)
              end

              res = Arrow::FlightSql::DoPutPreparedStatementResult.new(cmd.prepared_statement_handle)
              return Arrow::Flight::PutResult.new(res.to_protobuf)
            end
          end
        end

        table_name = descriptor.path.empty? ? "flight_put" : descriptor.path.join(".")
        total_rows = batches.sum(&.row_count).to_i64
        tbl = @session.register_batches(table_name, schema, batches)
        @mutex.synchronize { @ingested_tables << tbl }
        Arrow::Flight::PutResult.new("rows=#{total_rows}".to_slice)
      end

      # Dispatches Flight SQL actions (`CreatePreparedStatement`, `ClosePreparedStatement`,
      # `CancelQuery`, `CancelFlightInfo`, `"health"`, and custom actions).
      def do_action(action : Arrow::Flight::Action) : Array(Arrow::Flight::ActionResult)
        if custom = @mutex.synchronize { @actions[action.type]? }
          return custom.call(action.body)
        end

        case action.type
        when Arrow::FlightSql::ACTION_CREATE_PREPARED_STATEMENT
          any = Arrow::FlightSql::ProtobufAny.unpack(action.body)
          unless any.type_url == Arrow::FlightSql::TYPE_URL_ACTION_CREATE_PREPARED_STATEMENT_REQ
            raise Error.new("Expected #{Arrow::FlightSql::TYPE_URL_ACTION_CREATE_PREPARED_STATEMENT_REQ}, got #{any.type_url.inspect}")
          end
          req = Arrow::FlightSql::ActionCreatePreparedStatementRequest.from_protobuf(any.value)
          param_count = count_sql_placeholders(req.query)

          plan : LogicalPlan? = nil
          phys_plan : ExecutionPlan? = nil
          ds_schema : Arrow::Schema
          param_schema_bytes = Bytes.empty

          if param_count == 0
            p = @session.sql(req.query).build
            plan = p
            phys_plan = build_executable_physical_plan(p)
            ds_schema = p.schema
          else
            p_fields = Array(Arrow::Field).new(param_count) do |i|
              Arrow::Field.new("$#{i + 1}", Arrow::DataType.utf8_view, nullable: true)
            end
            param_schema_bytes = Arrow::Flight::WireCodec.encode_schema(Arrow::Schema.new(p_fields))

            ds_schema = begin
              probe_sql = substitute_placeholder_literals(req.query, Array(String).new(param_count, "NULL"))
              @session.sql(probe_sql).build.schema
            rescue
              Arrow::Schema.new([] of Arrow::Field)
            end
          end

          handle_id = @next_handle_id.add(1)
          handle_str = "qps-#{handle_id}"
          handle_bytes = handle_str.to_slice.dup
          entry = PreparedEntry.new(handle_id, handle_str, req.query, plan, phys_plan, ds_schema, param_count)

          evicted = [] of PreparedEntry
          @mutex.synchronize do
            evicted.concat(evict_expired_locked)
            while @max_prepared_statements > 0 && @prepared.size >= @max_prepared_statements
              if oldest = @prep_head
                unlink_prepared_locked(oldest)
                @prepared.delete(oldest.handle_str)
                @prepared_by_id.delete(oldest.handle_id)
                evicted << oldest
              else
                break
              end
            end
            @prepared[handle_str] = entry
            @prepared_by_id[handle_id] = entry
            append_prepared_tail_locked(entry)
          end
          evicted.each(&.release)

          res = Arrow::FlightSql::ActionCreatePreparedStatementResult.new(
            prepared_statement_handle: handle_bytes,
            dataset_schema: entry.encoded_schema,
            parameter_schema: param_schema_bytes
          )
          packed = Arrow::FlightSql::ProtobufAny.pack(
            Arrow::FlightSql::TYPE_URL_ACTION_CREATE_PREPARED_STATEMENT_RES,
            res.to_protobuf
          )
          [Arrow::Flight::ActionResult.new(packed)]
        when Arrow::FlightSql::ACTION_CLOSE_PREPARED_STATEMENT
          any = Arrow::FlightSql::ProtobufAny.unpack(action.body)
          unless any.type_url == Arrow::FlightSql::TYPE_URL_ACTION_CLOSE_PREPARED_STATEMENT_REQ
            raise Error.new("Expected #{Arrow::FlightSql::TYPE_URL_ACTION_CLOSE_PREPARED_STATEMENT_REQ}, got #{any.type_url.inspect}")
          end
          req = Arrow::FlightSql::ActionClosePreparedStatementRequest.from_protobuf(any.value)
          handle_str = String.new(req.prepared_statement_handle)
          removed = @mutex.synchronize do
            if e = @prepared.delete(handle_str)
              @prepared_by_id.delete(e.handle_id)
              unlink_prepared_locked(e)
              e
            else
              nil
            end
          end
          removed.try(&.release)
          [] of Arrow::Flight::ActionResult
        when Arrow::FlightSql::ACTION_CANCEL_QUERY
          cancel_res = handle_cancel_query(action.body, wrapped_any: true)
          packed = Arrow::FlightSql::ProtobufAny.pack(
            Arrow::FlightSql::TYPE_URL_ACTION_CANCEL_QUERY_RES,
            cancel_res.to_protobuf
          )
          [Arrow::Flight::ActionResult.new(packed)]
        when Arrow::FlightSql::ACTION_CANCEL_FLIGHT_INFO
          cancel_res = handle_cancel_query(action.body, wrapped_any: false)
          [Arrow::Flight::ActionResult.new(cancel_res.to_protobuf)]
        when "health"
          [Arrow::Flight::ActionResult.new("ok".to_slice)]
        else
          raise UnsupportedError.new("Unknown Flight SQL action: #{action.type.inspect}")
        end
      end

      # Releases all `MemoryTable`s ingested via `DoPut` and all prepared statement bound batches.
      def release_ingested : Nil
        entries = [] of PreparedEntry
        @mutex.synchronize do
          @ingested_tables.each(&.release)
          @ingested_tables.clear
          @prepared.each_value { |e| entries << e }
          @prepared.clear
          @prepared_by_id.clear
          @prep_head = nil
          @prep_tail = nil
          @pending_adhoc.clear
        end
        entries.each(&.release)
      end

      private def handle_cancel_query(body : Bytes, wrapped_any : Bool = true) : Arrow::FlightSql::ActionCancelQueryResult
        info_bytes = if wrapped_any && (any = Arrow::FlightSql::ProtobufAny.unpack?(body))
                       if any.type_url == Arrow::FlightSql::TYPE_URL_ACTION_CANCEL_QUERY_REQ
                         Arrow::FlightSql::ActionCancelQueryRequest.from_protobuf(any.value).info
                       else
                         any.value
                       end
                     else
                       Arrow::FlightSql::ActionCancelQueryRequest.from_protobuf(body).info
                     end

        keys = [] of String
        begin
          fi = Arrow::Flight::FlightInfo.from_proto(info_bytes)
          fi.endpoints.each do |ep|
            keys << ep.ticket.ticket.hexstring
          end
        rescue
          keys << info_bytes.hexstring unless info_bytes.empty?
        end

        cancelled_any = false
        tokens = [] of CancellationToken
        @mutex.synchronize do
          keys.each do |k|
            if list = @active_queries[k]?
              tokens.concat(list)
            end
          end
        end

        tokens.each do |tok|
          tok.cancel("Cancelled via Flight SQL CancelQuery")
          cancelled_any = true
        end

        Arrow::FlightSql::ActionCancelQueryResult.new(
          cancelled_any ? Arrow::FlightSql::CancelResult::Cancelled : Arrow::FlightSql::CancelResult::NotCancellable
        )
      end

      private def build_executable_physical_plan(plan : LogicalPlan) : ExecutionPlan
        phys = @session.create_physical_plan(plan)
        if phys.output_partitions > 1
          phys = Physical::CoalescePartitionsExec.new(phys)
        end
        phys
      end

      private def execute_tracked_physical(
        ticket_key : String,
        phys : ExecutionPlan,
        cached_schema_header : Bytes? = nil,
      ) : RecordBatchStream
        token = CancellationToken.new
        req_cancel = Arrow::Flight::RequestContext.current.try(&.cancellation)
        @mutex.synchronize do
          (@active_queries[ticket_key] ||= [] of CancellationToken) << token
        end

        begin
          cfg_snap = @session.config
          env = @session.runtime_env
          ctx = TaskContext.new(
            env,
            token,
            max_groups: cfg_snap.max_groups,
            query_timeout: cfg_snap.query_timeout,
            disk_manager: env.disk_manager,
            spill_memory_budget: cfg_snap.spill_memory_budget || env.spill_memory_budget,
            scan_bytes_limit: cfg_snap.scan_bytes_limit,
            memory_limit_bytes: cfg_snap.memory_limit_bytes,
          )
          inner = phys.execute(0, ctx)
          TrackedQueryStream.new(
            inner,
            token,
            req_cancel,
            -> { unregister_active_query(ticket_key, token) },
            cached_schema_header,
            phys.boundedness.bounded?,
          )
        rescue ex
          unregister_active_query(ticket_key, token)
          raise ex
        end
      end

      private def execute_tracked_query(
        ticket_key : String,
        plan : LogicalPlan,
        cached_schema_header : Bytes? = nil,
      ) : RecordBatchStream
        token = CancellationToken.new
        req_cancel = Arrow::Flight::RequestContext.current.try(&.cancellation)
        @mutex.synchronize do
          (@active_queries[ticket_key] ||= [] of CancellationToken) << token
        end

        begin
          inner = @session.execute_stream(plan, token)
          TrackedQueryStream.new(
            inner,
            token,
            req_cancel,
            -> { unregister_active_query(ticket_key, token) },
            cached_schema_header,
          )
        rescue ex
          unregister_active_query(ticket_key, token)
          raise ex
        end
      end

      private def unregister_active_query(ticket_key : String, token : CancellationToken) : Nil
        @mutex.synchronize do
          if list = @active_queries[ticket_key]?
            list.reject!(&.same?(token))
            @active_queries.delete(ticket_key) if list.empty?
          end
        end
      end

      private def flight_sql_get_flight_info(
        descriptor : Arrow::Flight::FlightDescriptor,
        any : Arrow::FlightSql::ProtobufAny,
      ) : Arrow::Flight::FlightInfo
        case any.type_url
        when Arrow::FlightSql::TYPE_URL_COMMAND_STATEMENT_QUERY
          cmd = Arrow::FlightSql::CommandStatementQuery.from_protobuf(any.value)
          plan = @session.sql(cmd.query).build
          schema_bytes = Arrow::Flight::WireCodec.encode_schema(plan.schema)
          schema_hdr = Arrow::Flight::WireCodec.encode_flight_schema_header(plan.schema)
          @mutex.synchronize do
            @pending_adhoc.shift if @pending_adhoc.size >= 64
            @pending_adhoc[cmd.query] = {plan, schema_hdr}
          end
          ticket_msg = Arrow::FlightSql::TicketStatementQuery.new(cmd.query.to_slice)
          ticket_bytes = Arrow::FlightSql::ProtobufAny.pack(
            Arrow::FlightSql::TYPE_URL_TICKET_STATEMENT_QUERY,
            ticket_msg.to_protobuf
          )
          make_flight_info(schema_bytes, descriptor, ticket_bytes)
        when Arrow::FlightSql::TYPE_URL_COMMAND_PREPARED_STATEMENT_QUERY
          cmd = Arrow::FlightSql::CommandPreparedStatementQuery.from_protobuf(any.value)
          entry = lookup_prepared!(cmd.prepared_statement_handle)
          make_flight_info(entry.encoded_schema, descriptor, descriptor.cmd)
        when Arrow::FlightSql::TYPE_URL_COMMAND_GET_CATALOGS
          Arrow::FlightSql::CommandGetCatalogs.from_protobuf(any.value)
          schema_bytes = Arrow::Flight::WireCodec.encode_schema(Arrow::FlightSql::FlightSqlSchemas.get_catalogs)
          make_flight_info(schema_bytes, descriptor, descriptor.cmd)
        when Arrow::FlightSql::TYPE_URL_COMMAND_GET_DB_SCHEMAS
          Arrow::FlightSql::CommandGetDbSchemas.from_protobuf(any.value)
          schema_bytes = Arrow::Flight::WireCodec.encode_schema(Arrow::FlightSql::FlightSqlSchemas.get_db_schemas)
          make_flight_info(schema_bytes, descriptor, descriptor.cmd)
        when Arrow::FlightSql::TYPE_URL_COMMAND_GET_TABLES
          cmd = Arrow::FlightSql::CommandGetTables.from_protobuf(any.value)
          schema_bytes = Arrow::Flight::WireCodec.encode_schema(Arrow::FlightSql::FlightSqlSchemas.get_tables(cmd.include_schema?))
          make_flight_info(schema_bytes, descriptor, descriptor.cmd)
        when Arrow::FlightSql::TYPE_URL_COMMAND_GET_TABLE_TYPES
          Arrow::FlightSql::CommandGetTableTypes.from_protobuf(any.value)
          schema_bytes = Arrow::Flight::WireCodec.encode_schema(Arrow::FlightSql::FlightSqlSchemas.get_table_types)
          make_flight_info(schema_bytes, descriptor, descriptor.cmd)
        when Arrow::FlightSql::TYPE_URL_COMMAND_GET_SQL_INFO
          Arrow::FlightSql::CommandGetSqlInfo.from_protobuf(any.value)
          schema_bytes = Arrow::Flight::WireCodec.encode_schema(Arrow::FlightSql::FlightSqlSchemas.get_sql_info)
          make_flight_info(schema_bytes, descriptor, descriptor.cmd)
        else
          raise UnsupportedError.new("Unsupported Flight SQL command: #{any.type_url.inspect}")
        end
      end

      private def execute_prepared_do_get(handle : Bytes, raw_ticket : Bytes) : RecordBatchStream
        entry = lookup_prepared!(handle)
        if phys = entry.phys_plan
          if entry.bounded_phys?
            cfg_snap = @session.config
            env = @session.runtime_env
            token = Arrow::Flight::RequestContext.current.try(&.cancellation) || CancellationToken.new
            ctx = TaskContext.new(
              env,
              token,
              max_groups: cfg_snap.max_groups,
              query_timeout: cfg_snap.query_timeout,
              disk_manager: env.disk_manager,
              spill_memory_budget: cfg_snap.spill_memory_budget || env.spill_memory_budget,
              scan_bytes_limit: cfg_snap.scan_bytes_limit,
              memory_limit_bytes: cfg_snap.memory_limit_bytes,
            )
            return BoundedPreparedStream.new(phys.execute(0, ctx), entry.encoded_schema_header)
          end
          return execute_tracked_physical(raw_ticket.hexstring, phys, entry.encoded_schema_header)
        end
        plan = entry.plan || begin
          if pb = entry.bound_params
            @session.sql(substitute_parameters(entry.sql, pb)).build
          elsif entry.param_count > 0
            raise Error.new("Prepared statement requires #{entry.param_count} bound parameter(s) before execution")
          else
            @session.sql(entry.sql).build
          end
        end
        execute_tracked_query(raw_ticket.hexstring, plan)
      end

      private def flight_sql_do_get(any : Arrow::FlightSql::ProtobufAny, raw_ticket : Bytes) : RecordBatchStream
        case any.type_url
        when Arrow::FlightSql::TYPE_URL_TICKET_STATEMENT_QUERY
          tsq = Arrow::FlightSql::TicketStatementQuery.from_protobuf(any.value)
          sql = String.new(tsq.statement_handle)
          pending = @mutex.synchronize { @pending_adhoc.delete(sql) }
          if pending
            plan, schema_hdr = pending
            execute_tracked_query(raw_ticket.hexstring, plan, schema_hdr)
          else
            execute_tracked_query(raw_ticket.hexstring, @session.sql(sql).build)
          end
        when Arrow::FlightSql::TYPE_URL_COMMAND_PREPARED_STATEMENT_QUERY
          cmd = Arrow::FlightSql::CommandPreparedStatementQuery.from_protobuf(any.value)
          execute_prepared_do_get(cmd.prepared_statement_handle, raw_ticket)
        when Arrow::FlightSql::TYPE_URL_COMMAND_GET_CATALOGS
          Arrow::FlightSql::CommandGetCatalogs.from_protobuf(any.value)
          stream_get_catalogs
        when Arrow::FlightSql::TYPE_URL_COMMAND_GET_DB_SCHEMAS
          cmd = Arrow::FlightSql::CommandGetDbSchemas.from_protobuf(any.value)
          stream_get_db_schemas(cmd)
        when Arrow::FlightSql::TYPE_URL_COMMAND_GET_TABLES
          cmd = Arrow::FlightSql::CommandGetTables.from_protobuf(any.value)
          stream_get_tables(cmd)
        when Arrow::FlightSql::TYPE_URL_COMMAND_GET_TABLE_TYPES
          Arrow::FlightSql::CommandGetTableTypes.from_protobuf(any.value)
          stream_get_table_types
        when Arrow::FlightSql::TYPE_URL_COMMAND_GET_SQL_INFO
          cmd = Arrow::FlightSql::CommandGetSqlInfo.from_protobuf(any.value)
          stream_get_sql_info(cmd)
        else
          raise UnsupportedError.new("Unsupported Flight SQL ticket: #{any.type_url.inspect}")
        end
      end

      private def make_flight_info(
        schema_bytes : Bytes,
        descriptor : Arrow::Flight::FlightDescriptor,
        ticket_bytes : Bytes,
      ) : Arrow::Flight::FlightInfo
        ep = Arrow::Flight::FlightEndpoint.new(
          Arrow::Flight::Ticket.new(ticket_bytes),
          [Arrow::Flight::Location.new(@location_uri)],
        )
        Arrow::Flight::FlightInfo.new(schema_bytes, descriptor, [ep])
      end

      private def parse_qps_handle_id(handle : Bytes) : Int64?
        n = handle.size
        return nil if n < 5
        return nil unless handle[0] == 'q'.ord.to_u8 && handle[1] == 'p'.ord.to_u8 &&
                          handle[2] == 's'.ord.to_u8 && handle[3] == '-'.ord.to_u8
        val = 0_i64
        i = 4
        while i < n
          b = handle[i]
          return nil if b < '0'.ord.to_u8 || b > '9'.ord.to_u8
          val = val * 10_i64 + (b - '0'.ord.to_u8).to_i64
          i += 1
        end
        val
      end

      private def append_prepared_tail_locked(entry : PreparedEntry) : Nil
        entry.prev = @prep_tail
        entry.next = nil
        if tail = @prep_tail
          tail.next = entry
        else
          @prep_head = entry
        end
        @prep_tail = entry
      end

      private def unlink_prepared_locked(entry : PreparedEntry) : Nil
        p = entry.prev
        n = entry.next
        if p
          p.next = n
        else
          @prep_head = n
        end
        if n
          n.prev = p
        else
          @prep_tail = p
        end
        entry.prev = nil
        entry.next = nil
      end

      private def move_prepared_to_tail_locked(entry : PreparedEntry) : Nil
        return if entry.same?(@prep_tail)
        unlink_prepared_locked(entry)
        append_prepared_tail_locked(entry)
      end

      private def lookup_prepared!(handle : Bytes) : PreparedEntry
        id = parse_qps_handle_id(handle)
        handle_str = id ? nil : String.new(handle)
        evicted : Array(PreparedEntry)? = nil
        found : PreparedEntry? = nil
        now = Time.instant

        @mutex.synchronize do
          if (oldest = @prep_head) && (now - oldest.last_accessed) >= @prepared_ttl
            evicted = evict_expired_locked(now)
          end
          entry = if id
                    @prepared_by_id[id]?
                  else
                    @prepared[handle_str.not_nil!]?
                  end
          if entry
            entry.last_accessed = now
            move_prepared_to_tail_locked(entry)
            found = entry
          end
        end

        evicted.try(&.each(&.release))
        found || raise Error.new("Prepared statement handle not found, expired, or closed: #{(handle_str || String.new(handle)).inspect}")
      end

      private def evict_expired_locked(now : Time::Instant = Time.instant) : Array(PreparedEntry)
        evicted = [] of PreparedEntry
        while (oldest = @prep_head) && (now - oldest.last_accessed) >= @prepared_ttl
          unlink_prepared_locked(oldest)
          @prepared.delete(oldest.handle_str)
          @prepared_by_id.delete(oldest.handle_id)
          evicted << oldest
        end
        evicted
      end

      private def count_sql_placeholders(sql : String) : Int32
        max_pos = 0
        q_count = 0
        in_single = false
        in_double = false
        i = 0
        bytes = sql.to_slice
        while i < bytes.size
          b = bytes[i]
          if in_single
            if b == '\''.ord.to_u8
              if i + 1 < bytes.size && bytes[i + 1] == '\''.ord.to_u8
                i += 2
                next
              end
              in_single = false
            end
            i += 1
          elsif in_double
            if b == '"'.ord.to_u8
              if i + 1 < bytes.size && bytes[i + 1] == '"'.ord.to_u8
                i += 2
                next
              end
              in_double = false
            end
            i += 1
          elsif b == '\''.ord.to_u8
            in_single = true
            i += 1
          elsif b == '"'.ord.to_u8
            in_double = true
            i += 1
          elsif b == '?'.ord.to_u8
            q_count += 1
            max_pos = q_count if q_count > max_pos
            i += 1
          elsif b == '$'.ord.to_u8 && i + 1 < bytes.size && bytes[i + 1] >= '1'.ord.to_u8 && bytes[i + 1] <= '9'.ord.to_u8
            j = i + 1
            num = 0
            while j < bytes.size && bytes[j] >= '0'.ord.to_u8 && bytes[j] <= '9'.ord.to_u8
              num = num * 10 + (bytes[j] - '0'.ord.to_u8).to_i32
              j += 1
            end
            max_pos = num if num > max_pos
            i = j
          else
            i += 1
          end
        end
        max_pos
      end

      private def substitute_parameters(sql : String, batch : Arrow::RecordBatch) : String
        raise Error.new("Parameter RecordBatch must have at least 1 row") if batch.row_count == 0
        literals = Array(String).new(batch.column_count) do |col_idx|
          format_sql_literal(batch[col_idx], 0)
        end
        substitute_placeholder_literals(sql, literals)
      end

      private def substitute_placeholder_literals(sql : String, literals : Array(String)) : String
        String.build(sql.bytesize + 32) do |io|
          q_idx = 0
          in_single = false
          in_double = false
          i = 0
          bytes = sql.to_slice
          while i < bytes.size
            b = bytes[i]
            if in_single
              io.write_byte(b)
              if b == '\''.ord.to_u8
                if i + 1 < bytes.size && bytes[i + 1] == '\''.ord.to_u8
                  io.write_byte(bytes[i + 1])
                  i += 2
                  next
                end
                in_single = false
              end
              i += 1
            elsif in_double
              io.write_byte(b)
              if b == '"'.ord.to_u8
                if i + 1 < bytes.size && bytes[i + 1] == '"'.ord.to_u8
                  io.write_byte(bytes[i + 1])
                  i += 2
                  next
                end
                in_double = false
              end
              i += 1
            elsif b == '\''.ord.to_u8
              in_single = true
              io.write_byte(b)
              i += 1
            elsif b == '"'.ord.to_u8
              in_double = true
              io.write_byte(b)
              i += 1
            elsif b == '?'.ord.to_u8
              if q_idx >= literals.size
                raise Error.new("Missing bound parameter for placeholder ##{q_idx + 1}")
              end
              io << literals[q_idx]
              q_idx += 1
              i += 1
            elsif b == '$'.ord.to_u8 && i + 1 < bytes.size && bytes[i + 1] >= '1'.ord.to_u8 && bytes[i + 1] <= '9'.ord.to_u8
              j = i + 1
              num = 0
              while j < bytes.size && bytes[j] >= '0'.ord.to_u8 && bytes[j] <= '9'.ord.to_u8
                num = num * 10 + (bytes[j] - '0'.ord.to_u8).to_i32
                j += 1
              end
              if num < 1 || num > literals.size
                raise Error.new("Missing bound parameter for placeholder $#{num}")
              end
              io << literals[num - 1]
              i = j
            else
              io.write_byte(b)
              i += 1
            end
          end
        end
      end

      private def format_sql_literal(col : Arrow::ColumnArray, row : Int32) : String
        return "NULL" if col.null?(row)
        case col
        when Arrow::BooleanArray
          col[row] ? "TRUE" : "FALSE"
        when Arrow::Int8Array   then col[row].not_nil!.to_s
        when Arrow::Int16Array  then col[row].not_nil!.to_s
        when Arrow::Int32Array  then col[row].not_nil!.to_s
        when Arrow::Int64Array  then col[row].not_nil!.to_s
        when Arrow::UInt8Array  then col[row].not_nil!.to_s
        when Arrow::UInt16Array then col[row].not_nil!.to_s
        when Arrow::UInt32Array then col[row].not_nil!.to_s
        when Arrow::UInt64Array then col[row].not_nil!.to_s
        when Arrow::Float32Array
          v = col[row].not_nil!
          raise Error.new("Cannot bind NaN/Infinity float parameter") unless v.finite?
          v.to_s
        when Arrow::Float64Array
          v = col[row].not_nil!
          raise Error.new("Cannot bind NaN/Infinity float parameter") unless v.finite?
          v.to_s
        when Arrow::Utf8ViewArray
          s = col[row].not_nil!
          "'#{s.gsub('\'', "''")}'"
        else
          raise UnsupportedError.new("Unsupported prepared statement parameter column type: #{col.data_type}")
        end
      end

      private class BoundedPreparedStream < RecordBatchStream
        include Arrow::Flight::CachedFlightSchemaStream

        @inner : RecordBatchStream
        @cached_schema_header : Bytes

        def initialize(@inner : RecordBatchStream, @cached_schema_header : Bytes)
        end

        def schema : Arrow::Schema
          @inner.schema
        end

        def cached_flight_schema_header : Bytes?
          @cached_schema_header
        end

        def bounded_flight_stream? : Bool
          true
        end

        def next_message : StreamMessage
          @inner.next_message
        end

        def close : Nil
          @inner.close
        end
      end

      private class TrackedQueryStream < RecordBatchStream
        include Arrow::Flight::CachedFlightSchemaStream

        @inner : RecordBatchStream
        @token : CancellationToken
        @req_cancel : CancellationToken?
        @on_done : Proc(Nil)
        @cached_schema_header : Bytes?
        @bounded : Bool
        @done = Atomic(Bool).new(false)

        def initialize(
          @inner : RecordBatchStream,
          @token : CancellationToken,
          @req_cancel : CancellationToken?,
          @on_done : Proc(Nil),
          @cached_schema_header : Bytes? = nil,
          @bounded : Bool = false,
        )
        end

        def cached_flight_schema_header : Bytes?
          @cached_schema_header
        end

        def bounded_flight_stream? : Bool
          @bounded
        end

        def schema : Arrow::Schema
          @inner.schema
        end

        def next_message : StreamMessage
          @token.check!
          @req_cancel.try(&.check!)
          msg = @inner.next_message
          if @token.cancelled? || @req_cancel.try(&.cancelled?)
            msg.release if msg.is_a?(Arrow::RecordBatch)
            @token.check!
            @req_cancel.try(&.check!)
          end
          if msg.is_a?(EndOfStream)
            mark_done
          end
          msg
        rescue ex
          mark_done
          raise ex
        end

        def close : Nil
          mark_done
          @inner.close
        end

        private def mark_done : Nil
          return if @done.swap(true)
          @on_done.call
        end
      end

      private def known_catalog_names : Array(String)
        names = [@session.default_catalog_name]
        @mutex.synchronize do
          @extra_catalogs.each do |c|
            names << c if !names.includes?(c) && @session.catalog?(c)
          end
        end
        names.sort!
      end

      private def stream_get_catalogs : RecordBatchStream
        schema = Arrow::FlightSql::FlightSqlSchemas.get_catalogs
        cats = known_catalog_names
        return SingleBatchStream.new(schema, nil) if cats.empty?

        pool = @session.memory_pool
        col = Arrow::Utf8ViewArray.from_values(cats, pool: pool)
        batch = Arrow::RecordBatch.new(schema, [col] of Arrow::ColumnArray)
        SingleBatchStream.new(schema, batch)
      end

      private def stream_get_db_schemas(cmd : Arrow::FlightSql::CommandGetDbSchemas) : RecordBatchStream
        schema = Arrow::FlightSql::FlightSqlSchemas.get_db_schemas
        cat_col_vals = [] of String
        sch_col_vals = [] of String

        target_catalogs = if c = cmd.catalog
                            @session.catalog?(c) ? [c] : [] of String
                          else
                            known_catalog_names
                          end

        target_catalogs.each do |cat_name|
          cat = @session.catalog?(cat_name)
          next unless cat
          cat.schema_names.sort!.each do |sch_name|
            if pat = cmd.db_schema_filter_pattern
              next unless sql_like_match?(sch_name, pat)
            end
            cat_col_vals << cat_name
            sch_col_vals << sch_name
          end
        end

        return SingleBatchStream.new(schema, nil) if sch_col_vals.empty?

        pool = @session.memory_pool
        cols = [] of Arrow::ColumnArray
        begin
          cols << Arrow::Utf8ViewArray.from_values(cat_col_vals, pool: pool)
          cols << Arrow::Utf8ViewArray.from_values(sch_col_vals, pool: pool)
          batch = Arrow::RecordBatch.new(schema, cols)
          SingleBatchStream.new(schema, batch)
        rescue ex
          cols.each(&.release)
          raise ex
        end
      end

      private def stream_get_tables(cmd : Arrow::FlightSql::CommandGetTables) : RecordBatchStream
        schema = Arrow::FlightSql::FlightSqlSchemas.get_tables(cmd.include_schema?)
        cat_vals = [] of String
        sch_vals = [] of String
        tbl_vals = [] of String
        type_vals = [] of String
        schema_bytes_vals = [] of Bytes

        target_catalogs = if c = cmd.catalog
                            @session.catalog?(c) ? [c] : [] of String
                          else
                            known_catalog_names
                          end

        target_catalogs.each do |cat_name|
          cat = @session.catalog?(cat_name)
          next unless cat
          cat.schema_names.sort!.each do |sch_name|
            if sp = cmd.db_schema_filter_pattern
              next unless sql_like_match?(sch_name, sp)
            end
            sch = cat.schema?(sch_name)
            next unless sch
            sch.table_names.sort!.each do |tbl_name|
              if tp = cmd.table_name_filter_pattern
                next unless sql_like_match?(tbl_name, tp)
              end
              provider = sch.table?(tbl_name)
              next unless provider
              ttype = provider.boundedness.unbounded? ? "STREAM" : "TABLE"
              unless cmd.table_types.empty?
                next unless cmd.table_types.includes?(ttype)
              end
              cat_vals << cat_name
              sch_vals << sch_name
              tbl_vals << tbl_name
              type_vals << ttype
              if cmd.include_schema?
                schema_bytes_vals << Arrow::Flight::WireCodec.encode_schema(provider.schema)
              end
            end
          end
        end

        return SingleBatchStream.new(schema, nil) if tbl_vals.empty?

        pool = @session.memory_pool
        cols = [] of Arrow::ColumnArray
        begin
          cols << Arrow::Utf8ViewArray.from_values(cat_vals, pool: pool)
          cols << Arrow::Utf8ViewArray.from_values(sch_vals, pool: pool)
          cols << Arrow::Utf8ViewArray.from_values(tbl_vals, pool: pool)
          cols << Arrow::Utf8ViewArray.from_values(type_vals, pool: pool)
          if cmd.include_schema?
            cols << Arrow::BinaryViewArray.from_values(schema_bytes_vals, pool: pool)
          end
          batch = Arrow::RecordBatch.new(schema, cols)
          SingleBatchStream.new(schema, batch)
        rescue ex
          cols.each(&.release)
          raise ex
        end
      end

      private def stream_get_table_types : RecordBatchStream
        schema = Arrow::FlightSql::FlightSqlSchemas.get_table_types
        pool = @session.memory_pool
        col = Arrow::Utf8ViewArray.from_values(["TABLE", "STREAM", "VIEW"], pool: pool)
        batch = Arrow::RecordBatch.new(schema, [col] of Arrow::ColumnArray)
        SingleBatchStream.new(schema, batch)
      end

      private def stream_get_sql_info(cmd : Arrow::FlightSql::CommandGetSqlInfo) : RecordBatchStream
        schema = Arrow::FlightSql::FlightSqlSchemas.get_sql_info
        all_info = sql_info_map

        keys = [] of UInt32
        vals = [] of Arrow::FlightSql::InfoValue
        if cmd.info.empty?
          all_info.each do |k, v|
            keys << k
            vals << v
          end
        else
          cmd.info.each do |id|
            if all_info.has_key?(id)
              keys << id
              vals << all_info[id]
            end
          end
        end

        return SingleBatchStream.new(schema, nil) if keys.empty?

        pool = @session.memory_pool
        cols = [] of Arrow::ColumnArray
        begin
          cols << Arrow::UInt32Array.from_values(keys, pool: pool)
          cols << Arrow::FlightSql::InfoValues.build(schema[1].data_type, vals, pool)
          batch = Arrow::RecordBatch.new(schema, cols)
          SingleBatchStream.new(schema, batch)
        rescue ex
          cols.each(&.release)
          raise ex
        end
      end

      private def sql_info_map : Hash(UInt32, Arrow::FlightSql::InfoValue)
        {
          Arrow::FlightSql::SqlInfo::FLIGHT_SQL_SERVER_NAME          => @server_name,
          Arrow::FlightSql::SqlInfo::FLIGHT_SQL_SERVER_VERSION       => @server_version,
          Arrow::FlightSql::SqlInfo::FLIGHT_SQL_SERVER_ARROW_VERSION => "15.0.0",
          Arrow::FlightSql::SqlInfo::FLIGHT_SQL_SERVER_READ_ONLY     => false,
          Arrow::FlightSql::SqlInfo::FLIGHT_SQL_SERVER_SQL           => true,
          Arrow::FlightSql::SqlInfo::FLIGHT_SQL_SERVER_SUBSTRAIT     => true,
          Arrow::FlightSql::SqlInfo::SQL_IDENTIFIER_QUOTE_CHAR       => "\"",
          Arrow::FlightSql::SqlInfo::SQL_ALL_TABLES_ARE_SELECTABLE   => true,
          Arrow::FlightSql::SqlInfo::SQL_SEARCH_STRING_ESCAPE        => "\\",
          Arrow::FlightSql::SqlInfo::SQL_TRANSACTIONS_SUPPORTED      => false,
        } of UInt32 => Arrow::FlightSql::InfoValue
      end

      private def sql_like_match?(value : String, pattern : String) : Bool
        v = value.chars
        p_chars = pattern.chars
        tokens = [] of Char | Symbol
        i = 0
        while i < p_chars.size
          ch = p_chars[i]
          if ch == '\\' && i + 1 < p_chars.size
            tokens << p_chars[i + 1]
            i += 2
          elsif ch == '%'
            tokens << :any_seq unless tokens.last? == :any_seq
            i += 1
          elsif ch == '_'
            tokens << :any_char
            i += 1
          else
            tokens << ch
            i += 1
          end
        end

        vi = 0
        ti = 0
        star_ti = -1
        star_vi = 0

        while vi < v.size
          if ti < tokens.size && (tokens[ti] == :any_char || tokens[ti] == v[vi])
            vi += 1
            ti += 1
          elsif ti < tokens.size && tokens[ti] == :any_seq
            star_ti = ti
            star_vi = vi
            ti += 1
          elsif star_ti != -1
            ti = star_ti + 1
            star_vi += 1
            vi = star_vi
          else
            return false
          end
        end

        while ti < tokens.size && tokens[ti] == :any_seq
          ti += 1
        end

        ti == tokens.size
      end

      private class SingleBatchStream < RecordBatchStream
        getter schema : Arrow::Schema

        @batch : Arrow::RecordBatch?
        @wm_sent = false
        @closed = false

        def initialize(@schema : Arrow::Schema, @batch : Arrow::RecordBatch? = nil)
        end

        def next_message : StreamMessage
          return EndOfStream.new if @closed

          if b = @batch
            @batch = nil
            return b
          end

          unless @wm_sent
            @wm_sent = true
            return Watermark::MAX
          end

          @closed = true
          EndOfStream.new
        end

        def close : Nil
          @closed = true
          if b = @batch
            @batch = nil
            b.release
          end
        end
      end
    end
  end
end
