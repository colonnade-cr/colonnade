require "sync"
require "arrow-flight"
require "queryflow-engine"

module QueryFlow
  # Apache Arrow Flight and Arrow Flight SQL services backed by `QueryFlow::Session`.
  #
  # - `QueryFlowFlightService` exposes direct SQL execution, table scans, `DoPut`
  #   ingestion, and custom actions over Arrow Flight.
  # - `FlightSqlService` adds the full Arrow Flight SQL command/prepared-statement/
  #   catalog metadata protocol and query cancellation.
  #
  # ```
  # require "queryflow"
  #
  # session = QueryFlow::Session.new
  # service = QueryFlow::Flight::QueryFlowFlightService.new(
  #   session,
  #   location_uri: "grpc://127.0.0.1:8815",
  # )
  # info = service.get_flight_info(Arrow::Flight::FlightDescriptor.for_cmd("SELECT 1 AS x".to_slice))
  # ```
  module Flight
    # Built-in `Arrow::Flight::FlightService` backed by a `QueryFlow::Session`.
    #
    # - `GetFlightInfo(CMD: sql)` -> plans SQL, returns schema + endpoint ticket `"sql:<sql>"`
    # - `GetFlightInfo(PATH: [table])` -> plans table scan, returns schema + ticket `"table:<table>"`
    # - `DoGet(ticket)` -> executes SQL or table scan and streams `RecordBatch`es
    # - `DoPut(PATH: [table], batches)` -> registers ingested batches as a `MemoryTable`
    # - `ListFlights` -> lists all registered tables in the default schema
    # - `DoAction` -> built-in `"health"` & `"list_tables"` plus custom action blocks
    #
    # ```
    # session = QueryFlow::Session.new
    # service = QueryFlow::Flight::QueryFlowFlightService.new(session)
    # service.register_action("ping") { |_| [Arrow::Flight::ActionResult.new("pong".to_slice)] }
    # ```
    class QueryFlowFlightService
      include Arrow::Flight::FlightService

      # Underlying `QueryFlow::Session` used to plan, execute, and ingest Flight requests.
      getter session : Session
      # Advertised Flight endpoint location URI (for example `"grpc://127.0.0.1:8815"`).
      getter location_uri : String

      @actions = {} of String => Proc(Bytes, Array(Arrow::Flight::ActionResult))
      @ingested_tables = [] of MemoryTable
      @mutex = Sync::RWLock.new

      # Creates a Flight service wrapping `session` and advertising `location_uri`.
      def initialize(@session : Session, @location_uri : String = "grpc://127.0.0.1:8815")
      end

      # Registers a custom `DoAction` handler for action `type`.
      def register_action(type : String, &block : Bytes -> Array(Arrow::Flight::ActionResult)) : Nil
        @mutex.write { @actions[type] = block }
      end

      # Plans a `CMD` (SQL) or `PATH` (table) descriptor and returns its schema and endpoint ticket.
      def get_flight_info(descriptor : Arrow::Flight::FlightDescriptor) : Arrow::Flight::FlightInfo
        plan = plan_for_descriptor(descriptor)
        schema_bytes = Arrow::Flight::WireCodec.encode_schema(plan.schema)
        ticket_bytes = if descriptor.type.cmd?
                         "sql:#{String.new(descriptor.cmd)}".to_slice
                       else
                         "table:#{descriptor.path.join(".")}".to_slice
                       end
        ep = Arrow::Flight::FlightEndpoint.new(
          Arrow::Flight::Ticket.new(ticket_bytes),
          [Arrow::Flight::Location.new(@location_uri)],
        )
        Arrow::Flight::FlightInfo.new(schema_bytes, descriptor, [ep])
      end

      # Lists `FlightInfo` descriptors for all tables in the session's default schema.
      def list_flights(criteria : Arrow::Flight::Criteria) : Array(Arrow::Flight::FlightInfo)
        default_sch = @session.default_catalog.schema?(@session.default_schema_name)
        return [] of Arrow::Flight::FlightInfo unless default_sch

        default_sch.table_names.sort!.map do |tname|
          desc = Arrow::Flight::FlightDescriptor.for_path([tname])
          get_flight_info(desc)
        end
      end

      # Executes the SQL or table ticket returned by `#get_flight_info` as a `RecordBatchStream`.
      def do_get(ticket : Arrow::Flight::Ticket) : RecordBatchStream
        raw = String.new(ticket.ticket)
        plan = if raw.starts_with?("sql:")
                 @session.sql(raw.lchop("sql:"))
               elsif raw.starts_with?("table:")
                 @session.table(raw.lchop("table:"))
               else
                 @session.sql(raw)
               end
        cancel = Arrow::Flight::RequestContext.current.try(&.cancellation) || CancellationToken.new
        @session.execute_stream(plan, cancel)
      end

      # Ingests `batches` into a `MemoryTable` registered under the descriptor's path.
      def do_put(
        descriptor : Arrow::Flight::FlightDescriptor,
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
      ) : Arrow::Flight::PutResult
        table_name = descriptor.path.empty? ? "flight_put" : descriptor.path.join(".")
        total_rows = batches.sum(&.row_count).to_i64
        tbl = @session.register_batches(table_name, schema, batches)
        @mutex.write { @ingested_tables << tbl }
        Arrow::Flight::PutResult.new("rows=#{total_rows}".to_slice)
      end

      # Executes custom actions registered via `#register_action` or built-in `"health"` / `"list_tables"`.
      def do_action(action : Arrow::Flight::Action) : Array(Arrow::Flight::ActionResult)
        if custom = @mutex.read { @actions[action.type]? }
          return custom.call(action.body)
        end

        case action.type
        when "health"
          [Arrow::Flight::ActionResult.new("ok".to_slice)]
        when "list_tables"
          default_sch = @session.default_catalog.schema?(@session.default_schema_name)
          names = default_sch ? default_sch.table_names.sort! : [] of String
          names.map { |n| Arrow::Flight::ActionResult.new(n.to_slice) }
        else
          raise UnsupportedError.new("Unknown Flight action: #{action.type.inspect}")
        end
      end

      # Releases all `MemoryTable`s ingested via `DoPut`.
      def release_ingested : Nil
        @mutex.write do
          @ingested_tables.each(&.release)
          @ingested_tables.clear
        end
      end

      private def plan_for_descriptor(descriptor : Arrow::Flight::FlightDescriptor) : LogicalPlan
        case descriptor.type
        when .cmd?
          @session.sql(String.new(descriptor.cmd)).build
        when .path?
          @session.table(descriptor.path.join(".")).build
        else
          raise Error.new("FlightDescriptor must specify CMD or PATH")
        end
      end
    end
  end
end
