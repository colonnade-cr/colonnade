require "http/server"
require "./spec_helper"

describe "QueryFlow Umbrella & Cross-Shard Integration" do
  it "supports Postgres-style -> and ->> JSON path operators in SQL" do
    with_checked_pool do |pool|
      session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
      session.register_builtin_functions

      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("payload", Arrow::DataType.utf8_view, nullable: false),
      ])

      ids = Arrow::Int64Array.from_values([1_i64, 2_i64], pool)
      payloads = Arrow::Utf8ViewArray.from_values([
        %({"user":{"name":"alice","tier":"pro"}}),
        %({"user":{"name":"bob","tier":"free"}}),
      ], pool)
      batch = Arrow::RecordBatch.new(schema, [ids.as(Arrow::ColumnArray), payloads.as(Arrow::ColumnArray)])
      tbl = session.register_batches("events", schema, [batch])

      begin
        out = session.collect(session.sql(<<-SQL))
          SELECT id, payload -> 'user' ->> 'name' AS uname
          FROM events
          WHERE payload -> 'user' ->> 'tier' = 'pro'
        SQL
        begin
          sel = out[0].selection
          idx = sel ? sel[0].to_i32 : 0
          out[0].row_count.should eq(1)
          out[0].columns[0].as(Arrow::Int64Array)[idx].should eq(1_i64)
          out[0].columns[1].as(Arrow::Utf8ViewArray)[idx].should eq("alice")
        ensure
          out.each(&.release)
        end
      ensure
        tbl.release
      end
    end
  end

  it "executes SQL EXPLAIN ANALYZE across NDJSON, Delta Lake, and System Catalog shards" do
    with_checked_pool do |pool|
      session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
      session.register_builtin_functions
      session.register_system_schema

      mem_store = QueryFlow::IOStore::MemoryObjectStore.new
      session.register_object_store("mem", mem_store)

      ndjson = %({"region":"us","amount":10.5}\n{"region":"eu","amount":20.0}\n)
      mem_store.put("orders.ndjson", ndjson.to_slice)
      session.register_ndjson("orders_json", "mem://orders.ndjson")

      delta_log = QueryFlow::Delta::DeltaLog.new(mem_store, "sales_delta")
      batches = session.collect(session.sql("SELECT region, amount FROM orders_json"))
      begin
        delta_log.append(batches[0].schema, batches, pool)
      ensure
        batches.each(&.release)
      end
      session.register_delta("sales_delta", "mem://sales_delta")

      explain_batches = session.collect(session.sql("EXPLAIN ANALYZE SELECT region, SUM(amount) AS total FROM sales_delta GROUP BY region"))
      begin
        plan_types = [] of String
        explain_text = ""
        explain_batches.each do |b|
          tcol = b.columns[0].as(Arrow::Utf8ViewArray)
          pcol = b.columns[1].as(Arrow::Utf8ViewArray)
          b.row_count.times do |i|
            pt = tcol[i].not_nil!
            plan_types << pt
            explain_text = pcol[i].not_nil! if pt == "explain_analyze"
          end
        end
        plan_types.should contain("explain_analyze")
        explain_text.should contain("rows=")
      ensure
        explain_batches.each(&.release)
      end

      result_batches, analyze_str = session.explain_analyze("SELECT COUNT(*) AS cnt FROM sales_delta")
      begin
        result_batches[0].columns[0].as(Arrow::Int64Array)[0].should eq(2_i64)
        analyze_str.should contain("rows=")
      ensure
        result_batches.each(&.release)
      end
    end
  end

  it "queries a Parquet file directly over S3ObjectStore (SigV4 + Range)" do
    with_checked_pool do |pool|
      objects = {} of String => Bytes
      mutex = Sync::Mutex.new

      server = HTTP::Server.new do |ctx|
        req = ctx.request
        auth = req.headers["Authorization"]?
        unless auth && auth.starts_with?("AWS4-HMAC-SHA256 ")
          ctx.response.status = HTTP::Status::FORBIDDEN
          next
        end
        key = req.path.lstrip('/').sub(/\Atest-bucket\//, "")
        case req.method
        when "PUT"
          body = req.body.try(&.getb_to_end) || Bytes.empty
          mutex.synchronize { objects[key] = body }
          ctx.response.status = HTTP::Status::OK
        when "HEAD"
          data = mutex.synchronize { objects[key]? }
          if data
            ctx.response.headers["Content-Length"] = data.size.to_s
            ctx.response.status = HTTP::Status::OK
          else
            ctx.response.status = HTTP::Status::NOT_FOUND
          end
        when "GET"
          data = mutex.synchronize { objects[key]? }
          unless data
            ctx.response.status = HTTP::Status::NOT_FOUND
            next
          end
          if range = req.headers["Range"]?
            if m = range.match(/bytes=(\d+)-(\d+)/)
              s = m[1].to_i
              e = Math.min(m[2].to_i, data.size - 1)
              slice = data[s..e]
              ctx.response.status = HTTP::Status::PARTIAL_CONTENT
              ctx.response.headers["Content-Length"] = slice.size.to_s
              ctx.response.write(slice)
              next
            end
          end
          ctx.response.status = HTTP::Status::OK
          ctx.response.headers["Content-Length"] = data.size.to_s
          ctx.response.write(data)
        end
      end

      addr = server.bind_tcp("127.0.0.1", 0)
      spawn { server.listen }
      Fiber.yield

      begin
        s3 = ObjectStore::S3ObjectStore.new(
          bucket: "test-bucket",
          region: "us-east-1",
          access_key: "AKIAIOSFODNN7EXAMPLE",
          secret_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
          endpoint: "http://127.0.0.1:#{addr.port}",
          path_style: true,
        )

        session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
        session.register_object_store("s3", s3)

        schema = Arrow::Schema.new([
          Arrow::Field.new("k", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("v", Arrow::DataType.float64, nullable: false),
        ])
        ks = Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool)
        vs = Arrow::Float64Array.from_values([10.0, 20.0, 30.0], pool)
        batch = Arrow::RecordBatch.new(schema, [ks.as(Arrow::ColumnArray), vs.as(Arrow::ColumnArray)])
        tbl = session.register_batches("src", schema, [batch])
        begin
          session.write_parquet(session.table("src"), "s3://data/sample.parquet").should eq(3_i64)
        ensure
          tbl.release
        end

        session.register_parquet("remote_pq", "s3://data/sample.parquet")
        out = session.collect(session.sql("SELECT SUM(v) AS total FROM remote_pq WHERE k >= 2"))
        begin
          out[0].columns[0].as(Arrow::Float64Array)[0].should eq(50.0)
        ensure
          out.each(&.release)
        end
      ensure
        server.close
      end
    end
  end

  it "combines vector, full-text search, geo, and Arrow IPC shards in one SQL session" do
    with_checked_pool do |pool|
      session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
      session.register_builtin_functions
      session.register_vector_functions
      session.register_search_functions
      session.register_geo_functions

      mem_store = QueryFlow::IOStore::MemoryObjectStore.new
      session.register_object_store("mem", mem_store)

      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("title", Arrow::DataType.utf8_view, nullable: false),
        Arrow::Field.new("emb", Arrow::DataType.utf8_view, nullable: false),
        Arrow::Field.new("loc", Arrow::DataType.utf8_view, nullable: false),
      ])

      ids = Arrow::Int64Array.from_values([1_i64, 2_i64], pool)
      titles = Arrow::Utf8ViewArray.from_values(["streaming crystal engine", "static batch tool"], pool)
      embs = Arrow::Utf8ViewArray.from_values(["[1.0, 0.0]", "[0.0, 1.0]"], pool)
      locs = Arrow::Utf8ViewArray.from_values(["POINT(5 5)", "POINT(50 50)"], pool)
      batch = Arrow::RecordBatch.new(schema, [
        ids.as(Arrow::ColumnArray),
        titles.as(Arrow::ColumnArray),
        embs.as(Arrow::ColumnArray),
        locs.as(Arrow::ColumnArray),
      ])

      tbl = session.register_batches("places", schema, [batch])
      begin
        session.write_arrow_ipc(session.table("places"), "mem://places.arrow").should eq(2_i64)
      ensure
        tbl.release
      end

      session.register_arrow_ipc("places_ipc", "mem://places.arrow")
      out = session.collect(session.sql(<<-SQL))
        SELECT id, cosine_distance(emb, '[1.0, 0.0]') AS dist, bm25_score(title, 'streaming crystal') AS score
        FROM places_ipc
        WHERE fts_match(title, 'streaming crystal')
          AND st_within(loc, 'POLYGON((0 0, 10 0, 10 10, 0 10, 0 0))')
      SQL
      begin
        sel = out[0].selection
        idx = sel ? sel[0].to_i32 : 0
        out[0].row_count.should eq(1)
        out[0].columns[0].as(Arrow::Int64Array)[idx].should eq(1_i64)
        out[0].columns[1].as(Arrow::Float64Array)[idx].not_nil!.should be_close(0.0, 1e-6)
        out[0].columns[2].as(Arrow::Float64Array)[idx].not_nil!.should be > 0.0
      ensure
        out.each(&.release)
      end
    end
  end

  it "runs QueryFlowFlightService, FlightSqlService, LocalDriver, and AdbcCatalog end-to-end with zero leaks" do
    with_checked_pool do |pool|
      ctx = Fiber::ExecutionContext::Parallel.new("queryflow-protocol-int", maximum: 2)
      session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))

      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("city", Arrow::DataType.utf8_view, nullable: false),
      ])
      batch = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool).as(Arrow::ColumnArray),
        Arrow::Utf8ViewArray.from_values(["nyc", "sf", "ldn"], pool).as(Arrow::ColumnArray),
      ])
      tbl = session.register_batches("cities", schema, [batch])

      begin
        # 1. Flight SQL Server + Arrow::FlightSql::Client
        fsql_service = QueryFlow::Flight::FlightSqlService.new(session)
        fsql_server = Arrow::Flight::FlightServer.new(fsql_service, host: "127.0.0.1", port: 0, pool: pool, exec_ctx: ctx)
        fsql_server.start
        fsql_client = Arrow::FlightSql::Client.connect("127.0.0.1", fsql_server.port, pool: pool)
        begin
          rsch, rbatches = fsql_client.execute("SELECT id, city FROM cities WHERE id >= 2 ORDER BY id")
          begin
            rsch.column_names.should eq(["id", "city"])
            rbatches.sum(&.row_count).should eq(2)
            rbatches[0]["id"].as(Arrow::Int64Array).to_a.should eq([2_i64, 3_i64])
            rbatches[0]["city"].as(Arrow::Utf8ViewArray).to_a.should eq(["sf", "ldn"])
          ensure
            rbatches.each(&.release)
          end

          info = fsql_client.get_sql_info_values
          info[Arrow::FlightSql::SqlInfo::FLIGHT_SQL_SERVER_NAME].should eq("QueryFlow")
          info[Arrow::FlightSql::SqlInfo::FLIGHT_SQL_SERVER_SQL].should be_true
          # `false` is a value as well, not a missing one
          read_only = [Arrow::FlightSql::SqlInfo::FLIGHT_SQL_SERVER_READ_ONLY]
          fsql_client.get_sql_info_values(read_only).should eq({read_only[0] => false})
        ensure
          fsql_client.close
          fsql_server.stop
          fsql_service.release_ingested
        end

        # 2. QueryFlow::ADBC::LocalDriver + AdbcCatalog federation + C ABI "local" driver
        uri = "queryflow://integration-test"
        QueryFlow::ADBC::LocalDriver.register_session(uri, session)
        begin
          c_driver = Arrow::ADBC::CDriverClient.for_driver("local", pool: pool)
          c_db = c_driver.open({"uri" => uri})
          c_conn = c_db.connect
          begin
            fed_session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
            fed_session.register_catalog("remote", QueryFlow::ADBC::AdbcCatalog.new(c_conn))
            out = fed_session.collect(fed_session.sql("SELECT city FROM remote.public.cities WHERE id = 1"))
            begin
              out.sum(&.row_count).should eq(1)
              out[0][0].as(Arrow::Utf8ViewArray)[0].should eq("nyc")
            ensure
              out.each(&.release)
            end
          ensure
            c_conn.close
            c_db.close
            c_driver.close
          end
        ensure
          QueryFlow::ADBC::LocalDriver.unregister_session(uri)
        end
      ensure
        tbl.release
      end
    end
  end
end
