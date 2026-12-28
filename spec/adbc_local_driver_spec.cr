require "./spec_helper"

private PARALLELISM = {% if flag?(:execution_context) %} System.cpu_count.to_i32 {% else %} 1 {% end %}

private def scalar(conn, sql : String) : Int64?
  stmt = conn.new_statement
  value : Int64? = nil
  begin
    stmt.sql_query = sql
    stmt.execute_query.each_batch do |batch|
      value = batch[0].as(Arrow::Int64Array)[0] unless batch.empty?
      batch.release
    end
  ensure
    stmt.close
  end
  value
end

describe Colonnade::ADBC::LocalDriver do
  it "runs queries of embedded databases across all cores by default" do
    with_checked_pool do |pool|
      driver = Colonnade::ADBC::LocalDriver.new(pool: pool)
      [{} of String => String, {"uri" => ":memory:"}].each do |options|
        db = driver.open(options)
        conn = db.connect
        begin
          conn.session.config.target_partitions.should eq(PARALLELISM)
          conn.memory_pool.should be(pool)

          schema = Arrow::Schema.new([
            Arrow::Field.new("k", Arrow::DataType.int64, nullable: false),
            Arrow::Field.new("v", Arrow::DataType.int64, nullable: false),
          ])
          batches = (0...32).map do |b|
            ids = Array(Int64).new(1_000) { |i| (b * 1_000 + i).to_i64 }
            Arrow::RecordBatch.new(schema, [
              Arrow::Int64Array.from_values(ids.map { |id| id % 100 }, pool: pool),
              Arrow::Int64Array.from_values(ids, pool: pool),
            ] of Arrow::ColumnArray)
          end
          table = conn.session.register_batches("t", schema, batches)
          sql = "SELECT SUM(s) AS total FROM (SELECT k, SUM(v) AS s FROM t GROUP BY k) g"
          scalar(conn, sql).should eq((0_i64...32_000_i64).sum)

          conn.session.config = Colonnade::SessionConfig.new(target_partitions: 1)
          scalar(conn, sql).should eq((0_i64...32_000_i64).sum)
          table.release
        ensure
          conn.close
          db.close
        end
      end
    end
  end

  it "shares one worker pool between embedded databases and leaves explicit sessions alone" do
    with_checked_pool do |pool|
      first = Colonnade::ADBC::LocalDriver.embedded_session(pool)
      second = Colonnade::ADBC::LocalDriver.embedded_session(pool)
      first.should_not be(second)
      first.runtime_env.execution_context.should be(second.runtime_env.execution_context)

      session = Colonnade::Session.new(Colonnade::RuntimeEnv.new(memory_pool: pool))
      db = Colonnade::ADBC::LocalDriver.new(session).open
      conn = db.connect
      conn.session.should be(session)
      conn.session.config.target_partitions.should eq(1)
      conn.close
      db.close
    end
  end
end
