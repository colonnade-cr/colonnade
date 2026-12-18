require "json"
require "file_utils"
require "../src/querious"

private struct BenchResult
  include JSON::Serializable

  getter name : String
  getter iterations : Int32
  getter min_ms : Float64
  getter median_ms : Float64
  getter p95_ms : Float64
  getter ops_per_sec : Float64
  getter items_per_sec : Float64
  getter unit : String

  def initialize(
    @name : String,
    @iterations : Int32,
    @min_ms : Float64,
    @median_ms : Float64,
    @p95_ms : Float64,
    @ops_per_sec : Float64,
    @items_per_sec : Float64,
    @unit : String,
  )
  end
end

private struct BenchReport
  include JSON::Serializable

  getter shard : String
  getter benchmarks : Array(BenchResult)

  def initialize(@shard : String, @benchmarks : Array(BenchResult))
  end
end

private def run_bench(
  name : String,
  items_per_iter : Int64,
  unit : String,
  warmup : Int32 = 2,
  iterations : Int32 = 10,
  &block : -> Nil
) : BenchResult
  warmup.times { block.call }

  samples = Array(Float64).new(iterations)
  iterations.times do
    t0 = Time.instant
    block.call
    samples << (Time.instant - t0).total_milliseconds
  end

  samples.sort!
  min_ms = samples.first
  median_ms = if samples.size.odd?
                samples[samples.size // 2]
              else
                (samples[samples.size // 2 - 1] + samples[samples.size // 2]) / 2.0
              end
  p95_idx = ((samples.size - 1) * 0.95).ceil.to_i
  p95_ms = samples[Math.min(p95_idx, samples.size - 1)]

  ops_per_sec = median_ms > 0.0 ? 1000.0 / median_ms : 0.0
  items_per_sec = items_per_iter.to_f64 * ops_per_sec

  BenchResult.new(
    name: name,
    iterations: iterations,
    min_ms: min_ms.round(3),
    median_ms: median_ms.round(3),
    p95_ms: p95_ms.round(3),
    ops_per_sec: ops_per_sec.round(1),
    items_per_sec: items_per_sec.round(1),
    unit: unit,
  )
end

private def print_report(report : BenchReport, json_mode : Bool) : Nil
  if json_mode
    puts report.to_json
    return
  end

  puts "=== #{report.shard} benchmarks ==="
  puts "%-34s %5s %10s %10s %10s %14s %s" % {"benchmark", "iters", "min(ms)", "med(ms)", "p95(ms)", "throughput", "unit"}
  puts "-" * 96
  report.benchmarks.each do |b|
    puts "%-34s %5d %10.3f %10.3f %10.3f %14.1f %s" % {
      b.name, b.iterations, b.min_ms, b.median_ms, b.p95_ms, b.items_per_sec, b.unit,
    }
  end
end

json_mode = ARGV.includes?("--json")
results = [] of BenchResult
sink = 0_i64

tmp_dir = File.tempname("querious_umbrella_bench")
Dir.mkdir_p(tmp_dir)

begin
  pool = Querious::Columnar::MemoryPool.new
  store = Querious::IOStore::LocalObjectStore.new(tmp_dir, durable: false)

  schema = Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
    Querious::Columnar::Field.new("service", Querious::Columnar::DataType.utf8_view, nullable: false),
    Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
    Querious::Columnar::Field.new("status", Querious::Columnar::DataType.int32, nullable: false),
    Querious::Columnar::Field.new("latency_ms", Querious::Columnar::DataType.float64, nullable: false),
  ])

  n = 100_000
  services = ["api-gateway", "checkout-svc", "payment-svc", "auth-svc", "search-svc", "billing-svc"]
  regions = ["us-east-1", "us-west-2", "eu-west-1", "ap-south-1"]

  ids = Array(Int64).new(n) { |i| i.to_i64 + 1_i64 }
  svcs = Array(String).new(n) { |i| services[i % services.size] }
  regs = Array(String).new(n) { |i| regions[i % regions.size] }
  statuses = Array(Int32).new(n) { |i| (i % 25 == 0) ? 500 : 200 }
  latencies = Array(Float64).new(n) { |i| ((i * 37) % 1000).to_f64 * 0.5 + 1.0 }

  src_batch = Querious::Columnar::RecordBatch.new(schema, [
    Querious::Columnar::Int64Array.from_values(ids, pool: pool).as(Querious::Columnar::ColumnArray),
    Querious::Columnar::Utf8ViewArray.from_values(svcs, pool: pool).as(Querious::Columnar::ColumnArray),
    Querious::Columnar::Utf8ViewArray.from_values(regs, pool: pool).as(Querious::Columnar::ColumnArray),
    Querious::Columnar::Int32Array.from_values(statuses, pool: pool).as(Querious::Columnar::ColumnArray),
    Querious::Columnar::Float64Array.from_values(latencies, pool: pool).as(Querious::Columnar::ColumnArray),
  ])

  session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
  session.register_builtin_functions
  session.register_object_store("local", store)
  src_tbl = session.register_batches("src_events", schema, [src_batch])

  sql = <<-SQL
    SELECT
      service,
      region,
      COUNT(*) AS cnt,
      AVG(latency_ms) AS avg_ms,
      APPROX_PERCENTILE(latency_ms, 0.95) AS p95_ms
    FROM parquet_events
    WHERE status = 200
    GROUP BY service, region
  SQL

  begin
    # 1. End-to-end write 100k rows -> Parquet on LocalObjectStore -> SQL GROUP BY + APPROX_PERCENTILE
    results << run_bench("e2e_parquet_sql_agg_100k", 100_000_i64, "rows/s", warmup: 2, iterations: 7) do
      written = session.write_parquet(session.table("src_events"), "local://events_100k.parquet")
      session.register_parquet("parquet_events", "local://events_100k.parquet")
      out = session.collect(session.sql(sql))
      begin
        sink &+= written
        out.each { |b| sink &+= b.row_count }
      ensure
        out.each(&.release)
      end
    end

    # 2. Query-only Parquet scan + GROUP BY + APPROX_PERCENTILE over 100k rows on LocalObjectStore
    results << run_bench("e2e_parquet_sql_query_100k", 100_000_i64, "rows/s", warmup: 2, iterations: 10) do
      out = session.collect(session.sql(sql))
      begin
        out.each { |b| sink &+= b.row_count }
      ensure
        out.each(&.release)
      end
    end
  ensure
    src_tbl.release
  end
ensure
  FileUtils.rm_rf(tmp_dir)
end

raise "unreachable" if sink == -1_i64
print_report(BenchReport.new("querious", results), json_mode)
