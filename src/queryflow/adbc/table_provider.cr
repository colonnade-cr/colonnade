require "sync"
require "arrow-adbc"
require "queryflow-engine"

module QueryFlow
  module ADBC
    # Translates safe QueryFlow `LogicalExpr` predicates and projections into standard
    # SQL for pushdown to any ADBC 1.1.0 data source.
    module AdbcSqlPushdown
      extend self

      # Number of seconds in a standard UTC day (`86_400`), used when formatting `Date32` literals.
      SECS_PER_DAY = 86_400_i64

      # Returns `true` if `expr` can be safely translated into standard SQL and
      # pushed down to an external ADBC source.
      def can_push?(expr : LogicalExpr) : Bool
        case expr
        when ColumnExpr
          true
        when LiteralExpr
          scalar_pushable?(expr.value)
        when BinaryExpr
          !binary_op_sql(expr.op).nil? && can_push?(expr.left) && can_push?(expr.right)
        when NotExpr
          can_push?(expr.expr)
        when IsNullExpr
          can_push?(expr.expr)
        when IsBoolExpr
          can_push?(expr.expr)
        when AliasExpr
          can_push?(expr.expr)
        when InListExpr
          !expr.list.empty? && can_push?(expr.expr) && expr.list.all? { |item| can_push?(item) }
        when LikeExpr
          !expr.case_insensitive? && expr.escape == '\\' && can_push?(expr.expr) && can_push?(expr.pattern)
        else
          false
        end
      end

      # Translates a `LogicalExpr` into a SQL snippet using `quote_char` for
      # identifier quoting, or returns `nil` if unsupported.
      def translate_expr(expr : LogicalExpr, quote_char : Char = '"') : String?
        case expr
        when ColumnExpr
          Arrow::ADBC::SqlUtils.quote_identifier(expr.name, quote_char)
        when LiteralExpr
          format_scalar(expr.value)
        when BinaryExpr
          op = binary_op_sql(expr.op)
          return nil unless op
          l = translate_expr(expr.left, quote_char)
          r = translate_expr(expr.right, quote_char)
          return nil unless l && r
          "(#{l} #{op} #{r})"
        when NotExpr
          inner = translate_expr(expr.expr, quote_char)
          return nil unless inner
          "(NOT #{inner})"
        when IsNullExpr
          inner = translate_expr(expr.expr, quote_char)
          return nil unless inner
          expr.negated? ? "(#{inner} IS NOT NULL)" : "(#{inner} IS NULL)"
        when IsBoolExpr
          inner = translate_expr(expr.expr, quote_char)
          return nil unless inner
          op = expr.negated? ? "IS NOT" : "IS"
          val = expr.expected? ? "TRUE" : "FALSE"
          "(#{inner} #{op} #{val})"
        when AliasExpr
          translate_expr(expr.expr, quote_char)
        when InListExpr
          return nil if expr.list.empty?
          target = translate_expr(expr.expr, quote_char)
          return nil unless target
          items = Array(String).new(expr.list.size)
          expr.list.each do |item|
            rendered = translate_expr(item, quote_char)
            return nil unless rendered
            items << rendered
          end
          op = expr.negated? ? "NOT IN" : "IN"
          "(#{target} #{op} (#{items.join(", ")}))"
        when LikeExpr
          return nil if expr.case_insensitive? || expr.escape != '\\'
          target = translate_expr(expr.expr, quote_char)
          pat = translate_expr(expr.pattern, quote_char)
          return nil unless target && pat
          op = expr.negated? ? "NOT LIKE" : "LIKE"
          "(#{target} #{op} #{pat})"
        else
          nil
        end
      end

      # Translates conjunctive filter expressions into `{where_clause, fully_pushed?}`.
      def translate_filters(
        filters : Array(LogicalExpr),
        quote_char : Char = '"',
      ) : {String?, Bool}
        clauses = [] of String
        fully_pushed = true

        filters.each do |filter|
          filter.split_conjuncts.each do |conjunct|
            if sql = translate_expr(conjunct, quote_char)
              clauses << sql
            else
              fully_pushed = false
            end
          end
        end

        {clauses.empty? ? nil : clauses.join(" AND "), fully_pushed}
      end

      # Builds a pushed-down `SELECT ... FROM ... [WHERE ...] [LIMIT ...]` query
      # string and reports whether every filter was pushed down (`{sql, fully_pushed?}`).
      def build_select(
        catalog : String?,
        db_schema : String?,
        table_name : String,
        columns : Array(String),
        filters : Array(LogicalExpr) = [] of LogicalExpr,
        fetch : Int64? = nil,
        quote_char : Char = '"',
      ) : {String, Bool}
        where_sql, fully_pushed = translate_filters(filters, quote_char)
        select_list = if columns.empty?
                        "1"
                      else
                        columns.map { |c| Arrow::ADBC::SqlUtils.quote_identifier(c, quote_char) }.join(", ")
                      end

        sql = String.build do |io|
          io << "SELECT " << select_list
          io << " FROM " << Arrow::ADBC::SqlUtils.quote_table_ref(catalog, db_schema, table_name, quote_char)
          if w = where_sql
            io << " WHERE " << w
          end
          if f = fetch
            if fully_pushed
              io << " LIMIT " << Math.max(f, 0_i64)
            end
          end
        end

        {sql, fully_pushed}
      end

      private def binary_op_sql(op : BinaryOp) : String?
        case op
        when .eq?  then "="
        when .neq? then "!="
        when .lt?  then "<"
        when .lte? then "<="
        when .gt?  then ">"
        when .gte? then ">="
        when .and? then "AND"
        when .or?  then "OR"
        when .add? then "+"
        when .sub? then "-"
        when .mul? then "*"
        when .div? then "/"
        else            nil
        end
      end

      private def scalar_pushable?(sv : ScalarValue) : Bool
        return true if sv.null?
        v = sv.value
        case v
        when Bool, Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64, String
          true
        when Float32
          v.finite?
        when Float64
          v.finite?
        else
          false
        end
      end

      private def format_scalar(sv : ScalarValue) : String?
        return "NULL" if sv.null?
        v = sv.value
        case sv.data_type.kind
        when .date32?
          if days = v.as?(Int32)
            iso = Time.unix(days.to_i64 * SECS_PER_DAY).to_utc.to_s("%Y-%m-%d")
            return "'#{iso}'"
          end
        when .timestamp?
          if raw = v.as?(Int64)
            unit = sv.data_type.time_unit || Arrow::TimeUnit::Nanosecond
            secs, nanos = case unit
                          when .second?      then {raw, 0}
                          when .millisecond? then {raw // 1_000, ((raw % 1_000) * 1_000_000).to_i32}
                          when .microsecond? then {raw // 1_000_000, ((raw % 1_000_000) * 1_000).to_i32}
                          else                    {raw // 1_000_000_000, (raw % 1_000_000_000).to_i32}
                          end
            if nanos < 0
              secs -= 1
              nanos += 1_000_000_000
            end
            t = Time.unix(secs).to_utc + nanos.nanoseconds
            return "'#{t.to_s("%Y-%m-%d %H:%M:%S.%6N")}'"
          end
        end

        case v
        when Bool
          v ? "TRUE" : "FALSE"
        when Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64
          v.to_s
        when Float32
          v.finite? ? v.to_s : nil
        when Float64
          v.finite? ? v.to_s : nil
        when String
          "'#{v.gsub('\'', "''")}'"
        else
          nil
        end
      end
    end

    # Physical execution operator scanning an ADBC table via a pushed-down SQL query.
    class AdbcScanExec < QueryFlow::ExecutionPlan
      # Backing federated `AdbcTableProvider` that supplies the ADBC connection.
      getter provider : AdbcTableProvider
      # Output `Arrow::Schema` produced by this scan (after any projection).
      getter schema : Arrow::Schema
      # Pushed-down SQL `SELECT` statement executed against the remote ADBC source.
      getter sql : String
      # Optional zero-based column indices projected from the source table.
      getter projection : Array(Int32)?
      # Logical filter expressions supplied to the scan.
      getter filters : Array(LogicalExpr)
      # Optional row-count limit pushed down to the remote query.
      getter fetch : Int64?

      # Creates a physical ADBC table scan operator for `provider` executing `sql`.
      def initialize(
        @provider : AdbcTableProvider,
        @schema : Arrow::Schema,
        @sql : String,
        @projection : Array(Int32)? = nil,
        @filters : Array(LogicalExpr) = [] of LogicalExpr,
        @fetch : Int64? = nil,
      )
      end

      # Returns `Boundedness::Bounded` because ADBC SQL scans produce finite result sets.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns an empty array because `AdbcScanExec` is a leaf scan operator.
      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      # Executes the pushed-down SQL query on partition `0` and streams aligned `Arrow::RecordBatch`es.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        raise ArgumentError.new("AdbcScanExec only supports partition 0, got #{partition}") unless partition == 0
        context.check_cancelled!

        stmt = @provider.connection.new_statement
        begin
          stmt.sql_query = @sql
          res = stmt.execute_query
          AdbcScanStream.new(stmt, res.stream, @schema, context)
        rescue ex
          stmt.close rescue nil
          raise ex
        end
      end

      # Writes a human-readable `EXPLAIN` description of this ADBC scan operator to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "AdbcScanExec: table=#{@provider.qualified_table_name}, sql=#{@sql.inspect}")
      end

      private class AdbcScanStream < QueryFlow::RecordBatchStream
        getter schema : Arrow::Schema

        @stmt : Arrow::ADBC::Statement
        @inner : Arrow::BatchStream
        @context : TaskContext
        @closed = Atomic(Bool).new(false)

        def initialize(
          @stmt : Arrow::ADBC::Statement,
          @inner : Arrow::BatchStream,
          @schema : Arrow::Schema,
          @context : TaskContext,
        )
        end

        def next_message : StreamMessage
          return EndOfStream.new if @closed.get
          @context.check_cancelled!

          if batch = @inner.next_batch
            if @schema.empty?
              rows = batch.row_count
              batch.release
              return Arrow::RecordBatch.new(@schema, [] of Arrow::ColumnArray, rows)
            end
            if SchemaEvolution.needs_alignment?(batch.schema, @schema)
              begin
                return SchemaEvolution.align_batch(batch, @schema, @context.memory_pool)
              ensure
                batch.release
              end
            end
            batch
          else
            close
            EndOfStream.new
          end
        rescue ex
          close
          raise ex
        end

        def close : Nil
          return if @closed.swap(true)
          begin
            @inner.close
          ensure
            @stmt.close rescue nil
          end
        end
      end
    end

    # Federated `QueryFlow::TableProvider` backed by any `Arrow::ADBC::Connection`
    # (`LocalConnection`, `FlightSqlConnection`, or dynamic C `CConnection`).
    #
    # Supports projection pushdown, safe `WHERE` filter pushdown, `LIMIT` pushdown,
    # and optional `INSERT INTO` via ADBC bulk ingestion (`IngestMode::Append`).
    #
    # ```
    # provider = QueryFlow::ADBC::AdbcTableProvider.new(
    #   connection,
    #   "events",
    #   db_schema: "public",
    # )
    # session.register_table("remote_events", provider)
    # batches = session.collect(session.sql("SELECT id FROM remote_events LIMIT 10"))
    # batches.each(&.release)
    # ```
    class AdbcTableProvider
      include QueryFlow::TableProvider

      # Underlying ADBC 1.1.0 connection used to introspect and query the remote table.
      getter connection : Arrow::ADBC::Connection
      # Unqualified remote table name.
      getter table_name : String
      # Optional remote catalog name qualifying `#table_name`.
      getter catalog : String?
      # Optional remote schema name qualifying `#table_name`.
      getter db_schema : String?
      # Identifier quoting character used when generating pushed-down SQL (default `'"'`).
      getter quote_char : Char

      @schema : Atomic(Arrow::Schema?)
      @last_pushed_sql = Atomic(String?).new(nil)

      # Creates a federated `TableProvider` for `table_name` over `connection`,
      # optionally supplying a pre-known `schema` to skip lazy introspection.
      def initialize(
        @connection : Arrow::ADBC::Connection,
        @table_name : String,
        @catalog : String? = nil,
        @db_schema : String? = nil,
        schema : Arrow::Schema? = nil,
        @quote_char : Char = '"',
      )
        @schema = Atomic(Arrow::Schema?).new(schema)
      end

      # Returns the dot-formatted `catalog.schema.table` reference.
      def qualified_table_name : String
        Arrow::ADBC::SqlUtils.format_table_ref(@catalog, @db_schema, @table_name)
      end

      # Returns the most recent SQL query pushed down by `#scan`, if any.
      def last_pushed_sql : String?
        @last_pushed_sql.get
      end

      # Returns the table's `Arrow::Schema`, lazily introspecting via
      # `Connection#get_table_schema` when not supplied at construction.
      def schema : Arrow::Schema
        if existing = @schema.get
          return existing
        end
        introspected = @connection.get_table_schema(@catalog, @db_schema, @table_name)
        old, _ = @schema.compare_and_set(nil, introspected)
        old || introspected
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def supports_filter_pushdown(filters : Array(LogicalExpr)) : Array(FilterPushdown)
        filters.map do |expr|
          AdbcSqlPushdown.can_push?(expr) ? FilterPushdown::Exact : FilterPushdown::Unsupported
        end
      end

      # Builds an `AdbcScanExec` physical plan pushing down `projection`, translatable
      # `filters`, and `fetch` (when all filters were pushed) into remote SQL.
      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        full_schema = self.schema
        out_schema = if proj = projection
                       full_schema.project(proj)
                     else
                       full_schema
                     end

        sql, fully_pushed = AdbcSqlPushdown.build_select(
          @catalog,
          @db_schema,
          @table_name,
          out_schema.column_names,
          filters,
          fetch,
          @quote_char,
        )
        @last_pushed_sql.set(sql)

        AdbcScanExec.new(
          self,
          out_schema,
          sql,
          projection,
          filters,
          fully_pushed ? fetch : nil,
        )
      end

      # Appends `batches` into the remote table via ADBC bulk ingestion
      # (`Arrow::ADBC::IngestMode::Append`).
      def insert_batches(
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Int64
        return 0_i64 if batches.empty?
        retained = batches.map(&.retain)
        stream = Arrow::ArrayBatchStream.new(self.schema, retained)
        stmt = @connection.new_statement
        begin
          stmt.ingest(
            @table_name,
            stream,
            mode: Arrow::ADBC::IngestMode::Append,
            catalog: @catalog,
            db_schema: @db_schema,
          )
        ensure
          stmt.close
        end
      end
    end

    # Federated `QueryFlow::SchemaProvider` exposing tables discovered within a single
    # remote ADBC schema.
    class AdbcSchemaProvider
      include QueryFlow::SchemaProvider

      # Underlying ADBC connection queried for tables in `#remote_schema`.
      getter connection : Arrow::ADBC::Connection
      # Optional remote catalog name scoping table discovery.
      getter remote_catalog : String?
      # Remote schema name represented by this provider.
      getter remote_schema : String
      # Identifier quoting character forwarded to child `AdbcTableProvider`s.
      getter quote_char : Char

      @mutex = Sync::RWLock.new
      @tables = {} of String => AdbcTableProvider
      @discovered = false

      # Creates a federated schema provider for `remote_schema` over `connection`,
      # optionally pre-populating `initial_tables` without an immediate `get_objects` round-trip.
      def initialize(
        @connection : Arrow::ADBC::Connection,
        @remote_schema : String,
        @remote_catalog : String? = nil,
        initial_tables : Array(String)? = nil,
        @quote_char : Char = '"',
      )
        if list = initial_tables
          list.each do |tname|
            @tables[tname] = AdbcTableProvider.new(
              @connection,
              tname,
              catalog: @remote_catalog,
              db_schema: @remote_schema,
              quote_char: @quote_char,
            )
          end
          @discovered = true
        end
      end

      # Re-queries `Connection#get_objects` to refresh the table list in this schema.
      def refresh : Nil
        stream = @connection.get_objects(
          depth: Arrow::ADBC::ObjectDepth::Tables,
          catalog: @remote_catalog,
          db_schema: @remote_schema,
        )
        cats = Arrow::ADBC::MetadataCodec.parse_objects_stream(stream)

        names = [] of String
        cats.each do |cat|
          next unless schemas = cat.db_schemas
          schemas.each do |sch|
            next unless sch.name == @remote_schema
            next unless tables = sch.tables
            tables.each { |t| names << t.name unless names.includes?(t.name) }
          end
        end

        @mutex.write do
          updated = {} of String => AdbcTableProvider
          names.each do |tname|
            updated[tname] = @tables[tname]? || AdbcTableProvider.new(
              @connection,
              tname,
              catalog: @remote_catalog,
              db_schema: @remote_schema,
              quote_char: @quote_char,
            )
          end
          @tables = updated
          @discovered = true
        end
      end

      def table_names : Array(String)
        ensure_discovered
        @mutex.read { @tables.keys.sort! }
      end

      def table?(name : String) : TableProvider?
        ensure_discovered
        @mutex.read { @tables[name]?.as(TableProvider?) }
      end

      private def ensure_discovered : Nil
        return if @mutex.read { @discovered }
        refresh
      end
    end

    # Federated `QueryFlow::CatalogProvider` auto-discovering schemas and tables from
    # any ADBC 1.1.0 `Connection` via `Connection#get_objects`.
    #
    # ```
    # catalog = QueryFlow::ADBC::AdbcCatalog.new(connection)
    # session.register_catalog("remote", catalog)
    # batches = session.collect(session.sql("SELECT * FROM remote.public.orders LIMIT 5"))
    # batches.each(&.release)
    # ```
    class AdbcCatalog
      include QueryFlow::CatalogProvider

      # Underlying ADBC connection queried for remote schemas and tables.
      getter connection : Arrow::ADBC::Connection
      # Optional remote catalog filter passed to `Connection#get_objects`.
      getter remote_catalog : String?
      # Identifier quoting character forwarded to discovered schemas and tables.
      getter quote_char : Char

      @mutex = Sync::RWLock.new
      @schemas = {} of String => AdbcSchemaProvider
      @discovered = false

      # Creates a federated `CatalogProvider` discovering schemas and tables from `connection`.
      def initialize(
        @connection : Arrow::ADBC::Connection,
        @remote_catalog : String? = nil,
        @quote_char : Char = '"',
      )
      end

      # Re-queries `Connection#get_objects` to refresh all schemas and tables.
      def refresh : Nil
        stream = @connection.get_objects(
          depth: Arrow::ADBC::ObjectDepth::Tables,
          catalog: @remote_catalog,
        )
        cats = Arrow::ADBC::MetadataCodec.parse_objects_stream(stream)

        discovered_schemas = Hash(String, {String?, Array(String)}).new
        cats.each do |cat|
          next unless schemas = cat.db_schemas
          schemas.each do |sch|
            t_names = (sch.tables || [] of Arrow::ADBC::TableObject).map(&.name)
            cat_ref = @remote_catalog || (cat.name.empty? ? nil : cat.name)
            if existing = discovered_schemas[sch.name]?
              t_names.each { |n| existing[1] << n unless existing[1].includes?(n) }
            else
              discovered_schemas[sch.name] = {cat_ref, t_names}
            end
          end
        end

        @mutex.write do
          updated = {} of String => AdbcSchemaProvider
          discovered_schemas.each do |sch_name, (cat_ref, t_names)|
            updated[sch_name] = AdbcSchemaProvider.new(
              @connection,
              sch_name,
              remote_catalog: cat_ref,
              initial_tables: t_names,
              quote_char: @quote_char,
            )
          end
          @schemas = updated
          @discovered = true
        end
      end

      def schema_names : Array(String)
        ensure_discovered
        @mutex.read { @schemas.keys.sort! }
      end

      def schema?(name : String) : SchemaProvider?
        ensure_discovered
        @mutex.read { @schemas[name]? }
      end

      private def ensure_discovered : Nil
        return if @mutex.read { @discovered }
        refresh
      end
    end
  end
end
