require "file_utils"
require "../src/querious"

# Self-contained cross-shard end-to-end pipeline validator for the umbrella `querious` shard.
# Proves that all Querious storage formats, query engines, domain extensions, and wire protocols
# compose seamlessly on a shared `Querious::Session` with zero impedance mismatch and zero
# `MemoryPool` leaks:
#   1. Canonical dataset (Int64, Float64, Utf8View, Timestamp, Bool, Geo WKT, Text, Vector + Metrics)
#   2. Multi-format write & read parity across Parquet, Vortex, Delta Lake, and Apache Iceberg
#   3. Identical analytical SQL (filters, aggregations, joins, window functions, ORDER BY) across all 4
#   4. Every query & protocol layer on the same session/data:
#      - SQL (`Querious::Session`)
#      - PromQL (`Querious::PromQL::Engine` instant + range vs. SQL ground truth)
#      - Substrait (protobuf round-trip vs. direct SQL execution)
#      - Geo (`st_within`, `st_distance`, `st_distance_sphere` vs. analytical ground truth)
#      - Search (`InvertedIndex` BM25 + `fts_match`/`bm25_score` vs. SQL `LIKE` ground truth)
#      - Vector (`HnswIndex` k-NN + SQL `cosine_distance` vs. brute-force ground truth)
#      - PGWire (live `Querious::PG::Server` + `WireClient` handshake & query vs. direct SQL)
#      - Flight SQL (live `FlightServer`/`FlightSqlService` + `FlightSqlClient` vs. direct SQL)
#   5. Final assertion: `pool.used_bytes == 0` and `pool.live_allocations == 0`
#
# Run standalone from `shards/querious`:
#   crystal run -Dexecution_context interop/validate.cr

def assert_true(cond : Bool, msg : String) : Nil
  raise "ASSERTION FAILED: #{msg}" unless cond
end

def assert_eq(actual, expected, msg : String) : Nil
  unless actual == expected
    raise "ASSERTION FAILED: #{msg} (expected #{expected.inspect}, got #{actual.inspect})"
  end
end

def assert_close(actual : Float64, expected : Float64, eps : Float64, msg : String) : Nil
  unless (actual - expected).abs <= eps
    raise "ASSERTION FAILED: #{msg} (expected #{expected} +/- #{eps}, got #{actual})"
  end
end

def normalize_batches(batches : Array(Querious::Columnar::RecordBatch)) : {Array(String), Array(Array(String))}
  return {[] of String, [] of Array(String)} if batches.empty?
  schema = batches[0].schema
  col_names = schema.column_names
  rows = [] of Array(String)

  batches.each do |batch|
    sel = batch.selection
    batch.row_count.times do |r|
      phys = sel ? sel[r].to_i32 : r
      row = Array(String).new(batch.column_count) do |c|
        raw_col = batch[c]
        col, idx = if raw_col.is_a?(Querious::Columnar::ConstantArray)
                     {raw_col.value, 0}
                   else
                     {raw_col, phys}
                   end
        if col.null?(idx)
          "NULL"
        else
          case col
          when Querious::Columnar::Int8Array     then col[idx].to_s
          when Querious::Columnar::Int16Array    then col[idx].to_s
          when Querious::Columnar::Int32Array    then col[idx].to_s
          when Querious::Columnar::Int64Array    then col[idx].to_s
          when Querious::Columnar::UInt8Array    then col[idx].to_s
          when Querious::Columnar::UInt16Array   then col[idx].to_s
          when Querious::Columnar::UInt32Array   then col[idx].to_s
          when Querious::Columnar::UInt64Array   then col[idx].to_s
          when Querious::Columnar::Float32Array  then sprintf("%.6f", col[idx].not_nil!)
          when Querious::Columnar::Float64Array  then sprintf("%.6f", col[idx].not_nil!)
          when Querious::Columnar::BooleanArray  then col[idx].to_s
          when Querious::Columnar::Utf8ViewArray then col[idx].to_s
          else                                        raise "Unexpected column array class #{col.class}"
          end
        end
      end
      rows << row
    end
  end

  {col_names, rows}
end

def query_normalized(session : Querious::Session, sql : String) : {Array(String), Array(Array(String))}
  batches = session.collect(session.sql(sql))
  begin
    normalize_batches(batches)
  ensure
    batches.each(&.release)
  end
end

puts "========================================================================"
puts "querious Umbrella Cross-Shard End-to-End Pipeline Validation"
puts "========================================================================"

t0 = Time.instant
work_dir = File.tempname("querious_umbrella_interop")
Dir.mkdir_p(work_dir)

pool = Querious::Columnar::MemoryPool.new
exec_ctx = {% if flag?(:execution_context) %}
             Fiber::ExecutionContext::Parallel.new("querious-umbrella-interop", maximum: 2)
           {% else %}
             Fiber::ExecutionContext.default
           {% end %}

begin
  session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: exec_ctx))
  session.register_builtin_functions
  session.register_geo_functions
  session.register_search_functions
  session.register_vector_functions

  local_store = ObjectStore::LocalObjectStore.new(work_dir)
  session.register_object_store("lake", local_store)

  # --------------------------------------------------------------------------
  # 1. Build rich canonical dataset + departments + metrics time-series
  # --------------------------------------------------------------------------
  ts_type = Querious::Columnar::DataType.timestamp(Querious::Columnar::TimeUnit::Microsecond)
  base_ts_us = 1_700_000_000_000_000_i64

  canonical_schema = Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
    Querious::Columnar::Field.new("dept_id", Querious::Columnar::DataType.int64, nullable: false),
    Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
    Querious::Columnar::Field.new("score", Querious::Columnar::DataType.float64, nullable: false),
    Querious::Columnar::Field.new("created_at", ts_type, nullable: false),
    Querious::Columnar::Field.new("active", Querious::Columnar::DataType.boolean, nullable: false),
    Querious::Columnar::Field.new("loc", Querious::Columnar::DataType.utf8_view, nullable: false),
    Querious::Columnar::Field.new("doc", Querious::Columnar::DataType.utf8_view, nullable: false),
    Querious::Columnar::Field.new("emb", Querious::Columnar::DataType.utf8_view, nullable: false),
  ])

  # 8 canonical rows spanning all data types and modalities
  raw_rows = [
    {1_i64, 10_i64, "us-east", 95.5, base_ts_us + 0_i64, true, "POINT(2 3)", "crystal streaming query engine fast crystal pipelines", "[1.0, 0.0, 0.0, 0.0]"},
    {2_i64, 20_i64, "us-east", 72.0, base_ts_us + 60_000_000_i64, true, "POINT(5 5)", "parquet columnar analytics storage format", "[0.95, 0.31, 0.0, 0.0]"},
    {3_i64, 10_i64, "eu-west", 88.25, base_ts_us + 120_000_000_i64, true, "POINT(8 2)", "crystal streaming analytics engine", "[0.80, 0.60, 0.0, 0.0]"},
    {4_i64, 30_i64, "eu-west", 41.0, base_ts_us + 180_000_000_i64, false, "POINT(25 30)", "batch warehouse report generator", "[0.0, 1.0, 0.0, 0.0]"},
    {5_i64, 20_i64, "ap-south", 63.75, base_ts_us + 240_000_000_i64, true, "POINT(40 15)", "vector hnsw similarity search index", "[0.0, 0.0, 1.0, 0.0]"},
    {6_i64, 10_i64, "us-east", 54.5, base_ts_us + 300_000_000_i64, false, "POINT(50 50)", "iceberg delta lakehouse tables", "[0.0, 0.0, 0.0, 1.0]"},
    {7_i64, 30_i64, "ap-south", 91.0, base_ts_us + 360_000_000_i64, true, "POINT(4 7)", "crystal streaming vector search engine", "[0.98, 0.20, 0.0, 0.0]"},
    {8_i64, 20_i64, "eu-west", 79.5, base_ts_us + 420_000_000_i64, true, "POINT(-10 20)", "distributed flight sql wire protocol", "[0.20, 0.98, 0.0, 0.0]"},
  ]

  build_canonical_batch = ->(p : Querious::Columnar::MemoryPool) do
    Querious::Columnar::RecordBatch.new(canonical_schema, [
      Querious::Columnar::Int64Array.from_values(raw_rows.map(&.[0]), pool: p),
      Querious::Columnar::Int64Array.from_values(raw_rows.map(&.[1]), pool: p),
      Querious::Columnar::Utf8ViewArray.from_values(raw_rows.map(&.[2]), pool: p),
      Querious::Columnar::Float64Array.from_values(raw_rows.map(&.[3]), pool: p),
      Querious::Columnar::Int64Array.from_values(raw_rows.map(&.[4]), pool: p, data_type: ts_type),
      Querious::Columnar::BooleanArray.from_values(raw_rows.map(&.[5]), pool: p),
      Querious::Columnar::Utf8ViewArray.from_values(raw_rows.map(&.[6]), pool: p),
      Querious::Columnar::Utf8ViewArray.from_values(raw_rows.map(&.[7]), pool: p),
      Querious::Columnar::Utf8ViewArray.from_values(raw_rows.map(&.[8]), pool: p),
    ] of Querious::Columnar::ColumnArray)
  end

  depts_schema = Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("dept_id", Querious::Columnar::DataType.int64, nullable: false),
    Querious::Columnar::Field.new("dept_name", Querious::Columnar::DataType.utf8_view, nullable: false),
  ])
  depts_batch = Querious::Columnar::RecordBatch.new(depts_schema, [
    Querious::Columnar::Int64Array.from_values([10_i64, 20_i64, 30_i64], pool: pool),
    Querious::Columnar::Utf8ViewArray.from_values(["platform", "storage", "ai"], pool: pool),
  ] of Querious::Columnar::ColumnArray)

  metrics_schema = Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("time_unix_nano", Querious::Columnar::DataType.int64, nullable: false),
    Querious::Columnar::Field.new("service_name", Querious::Columnar::DataType.utf8_view, nullable: false),
    Querious::Columnar::Field.new("name", Querious::Columnar::DataType.utf8_view, nullable: false),
    Querious::Columnar::Field.new("value", Querious::Columnar::DataType.float64, nullable: false),
    Querious::Columnar::Field.new("attributes_json", Querious::Columnar::DataType.utf8_view, nullable: false),
    Querious::Columnar::Field.new("tenant_id", Querious::Columnar::DataType.utf8_view, nullable: false),
  ])
  base_s = 1_700_000_000_i64
  base_ns = base_s * 1_000_000_000_i64
  metric_rows = [
    {base_ns, "api", "http_requests_total", 100.0, %({"env":"prod","instance":"a"}), "acme"},
    {base_ns + 60_000_000_000_i64, "api", "http_requests_total", 220.0, %({"env":"prod","instance":"a"}), "acme"},
    {base_ns, "api", "http_requests_total", 50.0, %({"env":"prod","instance":"b"}), "acme"},
    {base_ns + 60_000_000_000_i64, "api", "http_requests_total", 110.0, %({"env":"prod","instance":"b"}), "acme"},
    {base_ns, "worker", "http_requests_total", 40.0, %({"env":"prod","instance":"c"}), "acme"},
    {base_ns + 60_000_000_000_i64, "worker", "http_requests_total", 100.0, %({"env":"prod","instance":"c"}), "acme"},
    {base_ns + 60_000_000_000_i64, "api", "http_requests_total", 9999.0, %({"env":"prod","instance":"a"}), "other"},
  ]
  metrics_batch = Querious::Columnar::RecordBatch.new(metrics_schema, [
    Querious::Columnar::Int64Array.from_values(metric_rows.map(&.[0]), pool: pool),
    Querious::Columnar::Utf8ViewArray.from_values(metric_rows.map(&.[1]), pool: pool),
    Querious::Columnar::Utf8ViewArray.from_values(metric_rows.map(&.[2]), pool: pool),
    Querious::Columnar::Float64Array.from_values(metric_rows.map(&.[3]), pool: pool),
    Querious::Columnar::Utf8ViewArray.from_values(metric_rows.map(&.[4]), pool: pool),
    Querious::Columnar::Utf8ViewArray.from_values(metric_rows.map(&.[5]), pool: pool),
  ] of Querious::Columnar::ColumnArray)

  canonical_tbl = session.register_batches("canonical", canonical_schema, [build_canonical_batch.call(pool)])
  depts_tbl = session.register_batches("departments", depts_schema, [depts_batch])
  metrics_tbl = session.register_batches("otel_metrics", metrics_schema, [metrics_batch])

  begin
    # ------------------------------------------------------------------------
    # 2. Write canonical dataset across ALL 4 formats:
    #    Parquet, Vortex, Delta Lake, Apache Iceberg
    # ------------------------------------------------------------------------
    pq_uri = "lake://canonical.parquet"
    vx_uri = "lake://canonical.vortex"
    delta_uri = "lake://canonical_delta"
    iceberg_uri = "lake://canonical_iceberg"

    assert_eq(session.write_parquet(session.table("canonical"), pq_uri), 8_i64, "Parquet write rows")
    assert_eq(session.write_vortex(session.table("canonical"), vx_uri), 8_i64, "Vortex write rows")

    write_batch = build_canonical_batch.call(pool)
    begin
      delta_log = Querious::Delta::DeltaLog.new(local_store, "canonical_delta")
      delta_log.append(canonical_schema, [write_batch], pool)

      iceberg_table = Querious::Iceberg::IcebergTable.create(local_store, "canonical_iceberg", canonical_schema)
      iceberg_table.append([write_batch], pool, timestamp_ms: 1_700_000_001_000_i64)
    ensure
      write_batch.release
    end

    # Register all 4 formats back into the shared Session
    session.register_parquet("tbl_parquet", pq_uri)
    session.register_vortex("tbl_vortex", vx_uri)
    session.register_delta("tbl_delta", delta_uri)
    session.register_iceberg("tbl_iceberg", iceberg_uri)
    puts "  [PASS] 1. Wrote & registered canonical dataset across Parquet, Vortex, Delta Lake, and Iceberg"

    # ------------------------------------------------------------------------
    # 3. Assert 100% identical analytical SQL results across all 4 formats
    # ------------------------------------------------------------------------
    format_tables = ["tbl_parquet", "tbl_vortex", "tbl_delta", "tbl_iceberg"]

    queries = [
      {
        "filter + aggregation + timestamp + ORDER BY",
        ->(t : String) do
          <<-SQL
            SELECT region, COUNT(*) AS cnt, SUM(score) AS total_score, MIN(created_at) AS first_ts
            FROM #{t}
            WHERE active = true
            GROUP BY region
            ORDER BY region ASC
          SQL
        end,
      },
      {
        "JOIN with departments + filter + ORDER BY",
        ->(t : String) do
          <<-SQL
            SELECT t.id, d.dept_name, t.region, t.score
            FROM #{t} t
            JOIN departments d ON t.dept_id = d.dept_id
            WHERE t.score >= 60.0
            ORDER BY t.id ASC
          SQL
        end,
      },
      {
        "window functions (ROW_NUMBER + partitioned SUM) + ORDER BY",
        ->(t : String) do
          <<-SQL
            SELECT
              id,
              region,
              score,
              ROW_NUMBER() OVER (PARTITION BY region ORDER BY score DESC) AS rn,
              SUM(score) OVER (PARTITION BY region) AS reg_sum
            FROM #{t}
            ORDER BY region ASC, rn ASC
          SQL
        end,
      },
    ]

    queries.each do |q_label, sql_builder|
      baseline = query_normalized(session, sql_builder.call("canonical"))
      assert_true(!baseline[1].empty?, "#{q_label}: baseline must return rows")
      format_tables.each do |tbl_name|
        actual = query_normalized(session, sql_builder.call(tbl_name))
        assert_eq(actual, baseline, "#{q_label}: #{tbl_name} must match canonical exactly")
      end
    end
    puts "  [PASS] 2. 100% identical SQL results across Parquet, Vortex, Delta Lake, and Iceberg (filters, aggs, joins, windows)"

    # ------------------------------------------------------------------------
    # 4a. PromQL vs. SQL aggregate ground truth on shared `otel_metrics`
    # ------------------------------------------------------------------------
    prom = Querious::PromQL::Engine.new(session)
    eval_t = (base_s + 60_i64).to_f64

    # Instant sum by service_name vs. SQL SUM at latest timestamp
    prom_sums = prom.query_instant(%{sum by (service_name) (http_requests_total{env="prod"})}, eval_t, tenant_id: "acme")
    prom_sum_map = {} of String => Float64
    prom_sums.each { |s| prom_sum_map[s.labels["service_name"]] = s.value }

    sql_metric_batches = session.collect(session.sql(<<-SQL))
      SELECT service_name, SUM(value) AS total
      FROM otel_metrics
      WHERE tenant_id = 'acme' AND name = 'http_requests_total' AND time_unix_nano = #{base_ns + 60_000_000_000_i64}
      GROUP BY service_name
      ORDER BY service_name ASC
    SQL
    sql_sum_map = {} of String => Float64
    begin
      sql_metric_batches.each do |b|
        sc = b["service_name"].as(Querious::Columnar::Utf8ViewArray)
        vc = b["total"].as(Querious::Columnar::Float64Array)
        b.row_count.times { |i| sql_sum_map[sc[i].not_nil!] = vc[i].not_nil! }
      end
    ensure
      sql_metric_batches.each(&.release)
    end

    assert_eq(prom_sum_map.keys.sort, sql_sum_map.keys.sort, "PromQL vs SQL service_name keys")
    sql_sum_map.each do |svc, expected_val|
      assert_close(prom_sum_map[svc], expected_val, 1e-6, "PromQL instant sum for #{svc}")
    end

    # Rate query: api=(120/60 + 60/60)=3.0, worker=(60/60)=1.0
    prom_rates = prom.query_instant(%{sum by (service_name) (rate(http_requests_total{env="prod"}[5m]))}, eval_t, tenant_id: "acme")
    rate_map = {} of String => Float64
    prom_rates.each { |s| rate_map[s.labels["service_name"]] = s.value }
    assert_close(rate_map["api"], 3.0, 1e-6, "PromQL api rate")
    assert_close(rate_map["worker"], 1.0, 1e-6, "PromQL worker rate")

    # Range query over [base_s, base_s + 60] step 60s -> 3 series x 2 steps
    range_res = prom.query_range("http_requests_total", base_s.to_f64, eval_t, 60.0, tenant_id: "acme")
    assert_eq(range_res.size, 3, "PromQL range query series count")
    range_res.each { |rs| assert_eq(rs.values.size, 2, "PromQL range query step count") }
    puts "  [PASS] 3. PromQL instant, rate, and range queries matched SQL aggregate ground truth"

    # ------------------------------------------------------------------------
    # 4b. Substrait protobuf plan serialization round-trip vs. direct SQL
    # ------------------------------------------------------------------------
    substrait_sql = <<-SQL
      SELECT region, COUNT(*) AS cnt, SUM(score) AS total_score
      FROM tbl_parquet
      WHERE active = true AND score >= 60.0
      GROUP BY region
      ORDER BY total_score DESC, region ASC
    SQL
    orig_plan = session.sql(substrait_sql).build
    sub_bytes = Querious::Substrait.to_bytes(orig_plan)
    assert_true(!sub_bytes.empty?, "Substrait serialized bytes non-empty")
    decoded_plan = Querious::Substrait.from_bytes(sub_bytes, session)

    orig_batches = session.collect(orig_plan)
    rt_batches = session.collect(decoded_plan)
    begin
      assert_eq(normalize_batches(rt_batches), normalize_batches(orig_batches), "Substrait round-trip matches direct SQL")
    ensure
      orig_batches.each(&.release)
      rt_batches.each(&.release)
    end
    puts "  [PASS] 4. Substrait protobuf serialize/deserialize plan matched direct SQL execution"

    # ------------------------------------------------------------------------
    # 4c. Geo spatial predicates & distance functions vs. analytical ground truth
    # ------------------------------------------------------------------------
    fence_wkt = "POLYGON((0 0, 10 0, 10 10, 0 10, 0 0))"
    origin_wkt = "POINT(0 0)"
    fence_poly = Querious::Geo::Geometry.from_wkt(fence_wkt).as(Querious::Geo::Polygon)
    origin_pt = Querious::Geo::Point.new(0.0, 0.0)

    expected_geo_ids = [] of Int64
    expected_geo_dists = {} of Int64 => Float64
    raw_rows.each do |row|
      id = row[0]
      pt = Querious::Geo::Geometry.from_wkt(row[6]).as(Querious::Geo::Point)
      if Querious::Geo.within?(pt, fence_poly)
        expected_geo_ids << id
        expected_geo_dists[id] = Querious::Geo.distance_sphere(pt, origin_pt)
      end
    end
    expected_geo_ids.sort!

    geo_batches = session.collect(session.sql(<<-SQL))
      SELECT
        id,
        st_distance(loc, '#{origin_wkt}') AS euclid_dist,
        st_distance_sphere(loc, '#{origin_wkt}') AS sphere_dist
      FROM tbl_parquet
      WHERE st_within(loc, '#{fence_wkt}')
      ORDER BY id ASC
    SQL
    actual_geo_ids = [] of Int64
    begin
      geo_batches.each do |b|
        sel = b.selection
        id_col = b["id"].as(Querious::Columnar::Int64Array)
        eu_col = b["euclid_dist"].as(Querious::Columnar::Float64Array)
        sp_col = b["sphere_dist"].as(Querious::Columnar::Float64Array)
        b.row_count.times do |r|
          phys = sel ? sel[r].to_i32 : r
          id = id_col.raw_value(phys)
          actual_geo_ids << id
          pt = Querious::Geo::Geometry.from_wkt(raw_rows.find! { |rr| rr[0] == id }[6]).as(Querious::Geo::Point)
          expected_euclid = Math.sqrt(pt.x * pt.x + pt.y * pt.y)
          assert_close(eu_col.raw_value(phys), expected_euclid, 1e-6, "Geo st_distance for id=#{id}")
          assert_close(sp_col.raw_value(phys), expected_geo_dists[id], 1e-3, "Geo st_distance_sphere for id=#{id}")
        end
      end
    ensure
      geo_batches.each(&.release)
    end
    assert_eq(actual_geo_ids, expected_geo_ids, "Geo st_within matching IDs")
    assert_eq(actual_geo_ids, [1_i64, 2_i64, 3_i64, 7_i64], "Geo expected in-polygon IDs")
    puts "  [PASS] 5. Geo spatial predicates & Haversine/Euclidean distances matched analytical ground truth"

    # ------------------------------------------------------------------------
    # 4d. Full-Text Search (InvertedIndex BM25 + SQL fts_match/bm25_score vs SQL LIKE)
    # ------------------------------------------------------------------------
    fts_index = Querious::Search::InvertedIndex.new
    doc_batches = session.collect(session.sql("SELECT id, doc FROM tbl_parquet ORDER BY id ASC"))
    begin
      doc_batches.each do |b|
        id_col = b["id"].as(Querious::Columnar::Int64Array)
        doc_col = b["doc"].as(Querious::Columnar::Utf8ViewArray)
        b.row_count.times do |i|
          fts_index.add_document(id_col[i].not_nil!, doc_col[i].not_nil!)
        end
      end
    ensure
      doc_batches.each(&.release)
    end

    # Conjunctive BM25 search for "crystal streaming"
    bm25_hits = fts_index.search("crystal streaming", limit: 10, match_all: true)
    bm25_ids = bm25_hits.map(&.[0]).sort!

    # SQL LIKE ground truth
    like_batches = session.collect(session.sql(<<-SQL))
      SELECT id FROM tbl_parquet
      WHERE doc LIKE '%crystal%' AND doc LIKE '%streaming%'
      ORDER BY id ASC
    SQL
    like_ids = [] of Int64
    begin
      like_batches.each do |b|
        sel = b.selection
        id_col = b["id"].as(Querious::Columnar::Int64Array)
        b.row_count.times { |r| like_ids << id_col.raw_value(sel ? sel[r].to_i32 : r) }
      end
    ensure
      like_batches.each(&.release)
    end
    assert_eq(bm25_ids, like_ids, "InvertedIndex BM25 match IDs == SQL LIKE ground truth")
    assert_eq(bm25_ids, [1_i64, 3_i64, 7_i64], "expected FTS matching IDs")
    # Doc 1 mentions "crystal" twice and "streaming" once -> positive BM25 scores sorted descending
    assert_true(bm25_hits[0][1] >= bm25_hits[1][1] && bm25_hits[1][1] >= bm25_hits[2][1], "BM25 scores descending")

    # SQL fts_match + bm25_score over the Parquet table
    sql_fts_batches = session.collect(session.sql(<<-SQL))
      SELECT id, bm25_score(doc, 'crystal streaming') AS bscore
      FROM tbl_parquet
      WHERE fts_match(doc, 'crystal streaming')
      ORDER BY id ASC
    SQL
    sql_fts_ids = [] of Int64
    begin
      sql_fts_batches.each do |b|
        sel = b.selection
        id_col = b["id"].as(Querious::Columnar::Int64Array)
        sc_col = b["bscore"].as(Querious::Columnar::Float64Array)
        b.row_count.times do |r|
          phys = sel ? sel[r].to_i32 : r
          sql_fts_ids << id_col.raw_value(phys)
          assert_true(sc_col.raw_value(phys) > 0.0, "SQL bm25_score > 0")
        end
      end
    ensure
      sql_fts_batches.each(&.release)
    end
    assert_eq(sql_fts_ids, like_ids, "SQL fts_match IDs == SQL LIKE ground truth")
    puts "  [PASS] 6. Full-text search (InvertedIndex BM25 + SQL fts_match/bm25_score) matched SQL LIKE ground truth"

    # ------------------------------------------------------------------------
    # 4e. Vector Search (HNSW k-NN + SQL cosine_distance vs. brute-force ground truth)
    # ------------------------------------------------------------------------
    hnsw = Querious::Vector::HnswIndex.new(
      metric: Querious::Vector::Metric::Cosine,
      m: 16,
      ef_construction: 100,
      ef_search: 64,
      seed: 42_u64,
    )
    vectors_by_id = {} of Int64 => Array(Float32)

    vec_batches = session.collect(session.sql("SELECT id, emb FROM tbl_parquet ORDER BY id ASC"))
    begin
      vec_batches.each do |b|
        id_col = b["id"].as(Querious::Columnar::Int64Array)
        emb_col = b["emb"].as(Querious::Columnar::Utf8ViewArray)
        b.row_count.times do |i|
          id = id_col[i].not_nil!
          vec = Querious::Vector.parse_vector_f32(emb_col[i].not_nil!)
          vectors_by_id[id] = vec
          hnsw.add(id, vec)
        end
      end
    ensure
      vec_batches.each(&.release)
    end

    query_vec_str = "[1.0, 0.0, 0.0, 0.0]"
    query_vec = [1.0_f32, 0.0_f32, 0.0_f32, 0.0_f32]

    # Exact brute-force top-3 ground truth
    brute_top3 = vectors_by_id.map { |id, v| {id, Querious::Vector.cosine_distance(query_vec, v)} }
      .sort_by { |pair| {pair[1], pair[0]} }
      .first(3)
    hnsw_top3 = hnsw.search(query_vec, 3)

    assert_eq(hnsw_top3.map(&.[0]), brute_top3.map(&.[0]), "HNSW top-3 IDs == brute-force ground truth")
    3.times do |i|
      assert_close(hnsw_top3[i][1], brute_top3[i][1], 1e-6, "HNSW top-3 distance[#{i}]")
    end

    # SQL cosine_distance top-3 on tbl_parquet
    sql_vec_batches = session.collect(session.sql(<<-SQL))
      SELECT id, cosine_distance(emb, '#{query_vec_str}') AS dist
      FROM tbl_parquet
      ORDER BY dist ASC, id ASC
      LIMIT 3
    SQL
    sql_top3 = [] of {Int64, Float64}
    begin
      sql_vec_batches.each do |b|
        id_col = b["id"].as(Querious::Columnar::Int64Array)
        d_col = b["dist"].as(Querious::Columnar::Float64Array)
        b.row_count.times { |i| sql_top3 << {id_col[i].not_nil!, d_col[i].not_nil!} }
      end
    ensure
      sql_vec_batches.each(&.release)
    end
    assert_eq(sql_top3.map(&.[0]), brute_top3.map(&.[0]), "SQL cosine_distance top-3 IDs == brute-force ground truth")
    assert_eq(sql_top3.map(&.[0]), [1_i64, 7_i64, 2_i64], "expected top-3 nearest neighbor IDs")
    3.times do |i|
      assert_close(sql_top3[i][1], brute_top3[i][1], 1e-6, "SQL cosine_distance top-3 dist[#{i}]")
    end
    puts "  [PASS] 7. Vector search (HNSW k-NN + SQL cosine_distance) matched brute-force ground truth"

    # ------------------------------------------------------------------------
    # 4f. PGWire live server on ephemeral port + WireClient handshake & query
    # ------------------------------------------------------------------------
    pg_sql = <<-SQL
      SELECT d.dept_name AS dept_name, COUNT(*) AS cnt, SUM(t.score) AS total_score
      FROM tbl_iceberg t
      JOIN departments d ON t.dept_id = d.dept_id
      WHERE t.active = true
      GROUP BY d.dept_name
      ORDER BY dept_name ASC
    SQL
    pg_expected_cols, pg_expected_rows = query_normalized(session, pg_sql)

    pg_server = Querious::PG::Server.new(session, host: "127.0.0.1", port: 0, exec_ctx: exec_ctx)
    pg_server.start
    begin
      pg_client = Querious::PG::WireClient.connect(
        "127.0.0.1",
        pg_server.port,
        user: "querious",
        database: "querious",
        ssl_negotiate: true,
      )
      begin
        assert_eq(pg_client.ready_status, 'I', "PGWire ReadyForQuery idle")
        pg_cols, pg_rows = pg_client.simple_query(pg_sql)
        assert_eq(pg_cols, pg_expected_cols, "PGWire column names match direct SQL")
        assert_eq(pg_rows.size, pg_expected_rows.size, "PGWire row count matches direct SQL")
        pg_rows.each_with_index do |row, idx|
          assert_eq(row[0], pg_expected_rows[idx][0], "PGWire dept_name[#{idx}]")
          assert_eq(row[1], pg_expected_rows[idx][1], "PGWire cnt[#{idx}]")
          assert_close(row[2].not_nil!.to_f64, pg_expected_rows[idx][2].to_f64, 1e-6, "PGWire total_score[#{idx}]")
        end
      ensure
        pg_client.close
      end
    ensure
      pg_server.stop
    end
    puts "  [PASS] 8. Live PGWire server + WireClient handshake & Iceberg JOIN matched direct SQL"

    # ------------------------------------------------------------------------
    # 4g. Flight SQL live server on ephemeral port + FlightSqlClient query
    # ------------------------------------------------------------------------
    flight_sql_delta = <<-SQL
      SELECT region, COUNT(*) AS cnt, SUM(score) AS total_score
      FROM tbl_delta
      WHERE active = true
      GROUP BY region
      ORDER BY region ASC
    SQL
    flight_sql_vortex = <<-SQL
      SELECT id, region, score
      FROM tbl_vortex
      WHERE score >= 80.0
      ORDER BY id ASC
    SQL
    expected_delta = query_normalized(session, flight_sql_delta)
    expected_vortex = query_normalized(session, flight_sql_vortex)

    flight_service = Querious::Flight::FlightSqlService.new(session)
    flight_server = Querious::Flight::FlightServer.new(flight_service, host: "127.0.0.1", port: 0, pool: pool, exec_ctx: exec_ctx)
    flight_server.start
    begin
      flight_client = Querious::Flight::FlightSqlClient.connect("127.0.0.1", flight_server.port, pool: pool)
      begin
        # Ad-hoc SQL query over Delta Lake table
        _fschema, fbatches = flight_client.execute(flight_sql_delta)
        begin
          assert_eq(normalize_batches(fbatches), expected_delta, "Flight SQL ad-hoc Delta query matches direct SQL")
        ensure
          fbatches.each(&.release)
        end

        # Prepared statement query over Vortex table
        stmt = flight_client.prepare(flight_sql_vortex)
        begin
          _pschema, pbatches = stmt.execute
          begin
            assert_eq(normalize_batches(pbatches), expected_vortex, "Flight SQL prepared Vortex query matches direct SQL")
          ensure
            pbatches.each(&.release)
          end
        ensure
          stmt.close
        end
      ensure
        flight_client.close
      end
    ensure
      flight_server.stop
      flight_service.release_ingested
    end
    puts "  [PASS] 9. Live Flight SQL server + FlightSqlClient (Delta ad-hoc + Vortex prepared) matched direct SQL"
  ensure
    canonical_tbl.release
    depts_tbl.release
    metrics_tbl.release
  end

  # --------------------------------------------------------------------------
  # 5. Assert zero MemoryPool leaks at the end of the full cross-shard pipeline
  # --------------------------------------------------------------------------
  pool.trim_cache
  assert_eq(pool.used_bytes, 0_i64, "final MemoryPool used_bytes == 0")
  assert_eq(pool.live_allocations, 0_i64, "final MemoryPool live_allocations == 0")
  puts "  [PASS] 10. Zero MemoryPool leaks (used_bytes=0, live_allocations=0)"
ensure
  FileUtils.rm_rf(work_dir)
end

elapsed = (Time.instant - t0).total_seconds
puts "PASS: querious umbrella cross-shard end-to-end validation succeeded in #{sprintf("%.2f", elapsed)}s!"
