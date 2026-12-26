require "./sql_helper"
require "socket"
require "../src/arrow-ducklake/postgres"

module Arrow::DuckLake
  describe SQL::PostgresBackend do
    it "explains why it cannot connect" do
      expect_raises(ArgumentError, "Invalid PostgreSQL connection string") { DuckLake.open_postgres("host") }
      # A server that was closed again, so nothing listens on its port
      server = TCPServer.new("127.0.0.1", 0)
      port = server.local_address.port
      server.close
      expect_raises(DuckLakeError, /Cannot connect to the PostgreSQL server at 127\.0\.0\.1: .*refused/) do
        DuckLake.open("ducklake:postgres:host=127.0.0.1 port=#{port} dbname=lake")
      end
    end
  end

  # Needs a server and a database in which schemas can be created, such as
  # DUCKLAKE_POSTGRES_URL=postgres://postgres:password@localhost/postgres
  if url = ENV["DUCKLAKE_POSTGRES_URL"]?
    describe "catalogs in PostgreSQL" do
      it "keep a lake through all kinds of changes" do
        with_postgres(url) do |lake, name, _, pool|
          columns = schema(id: DT.int64, v: DT.int32, s: DT.utf8_view, d: DT.decimal128(9, 2), at: DT.timestamp(TimeUnit::Microsecond), raw: DT.binary_view)
          table = lake.create_table("main", "t", columns, partition_by: ["bucket(2, id)"], comment: "it's ?")
          before = lake.current_snapshot_id
          [3, 40].each do |count|
            append(table, pool, (0_i64...count).to_a, (0...count).to_a, (0...count).map { |i| i.odd? ? "nul\0 #{i}?" : nil },
              (0...count).map { |i| Int128.new(i) }, (0...count).map { |i| -1_i64 * i }, (0...count).map { |i| Bytes[0, i] })
          end
          table.row_count.should eq(43)
          rows(table, pool)[-1].should eq([39_i64, 39, "nul\0 39?", Int128.new(39), -39_i64, Bytes[0, 39]])
          table.delete(Pred.lt("id", 2_i64), pool: pool).deleted.should eq(4)
          table.update({"s" => "it's $1 ?"}, where: Pred.gt("v", 30), pool: pool).updated.should eq(9)
          matching(table, pool, Pred.eq("s", "it's $1 ?")).size.should eq(9)
          table.rename_column("v", "w")
          table.add_column("extra", DT.date32, default: 7)
          lake.create_view("main", "v", "SELECT '?' FROM t")
          lake.list_views("main").map(&.sql).should eq(["SELECT '?' FROM t"])
          lake.table_tags("main", "t").should eq({"comment" => "it's ?"})
          expected = rows(table, pool)
          lake.flush_inlined_data(pool: pool)
          lake.rewrite_data_files(delete_threshold: 0.0, pool: pool)
          lake.merge_adjacent_files(pool: pool)
          rows(table, pool).should eq(expected)
          table.at_snapshot(before).row_count.should eq(0)
          lake.expire_snapshots(older_than_snapshot_id: lake.current_snapshot_id)
          lake.cleanup_old_files(older_than: Time.utc + 1.hour).should_not be_empty
          again = DuckLake.open_postgres(url, schema: name, create: false)
          rows(again.table("main", "t"), pool).should eq(expected)
          again.close
        end
      end

      it "wait for another writer no longer than they may" do
        with_postgres(url) do |lake, name, _, _|
          DB.open(url) do |db|
            db.transaction do |other|
              # As a client that wrote and has not committed
              other.connection.exec("LOCK TABLE #{name}.ducklake_snapshot IN ROW EXCLUSIVE MODE")
              patient = DuckLake.open_postgres(url, schema: name, create: false, busy_timeout: 100.milliseconds)
              begin
                start = Time.instant
                expect_raises(ConflictError, "lock timeout") { patient.create_schema("s") }
                # Changes that read first are not redone then.
                expect_raises(ConflictError, "lock timeout") { patient.transaction { |tx| tx.create_table("main", "t", schema(id: DT.int64)) } }
                start.elapsed.should be < 1.seconds
                patient.current_snapshot_id.should eq(lake.current_snapshot_id)
                other.rollback
                patient.create_schema("s")
              ensure
                patient.close
              end
            end
          end
          expect_raises(ArgumentError, "busy_timeout") { DuckLake.open_postgres(url, schema: name, busy_timeout: 0.seconds) }
          limit = ->(from : Lake) { from.backend.read(&.query("SELECT current_setting('lock_timeout')"))[0][0] }
          limit.call(lake).should eq("30s")
          DB.open(url) do |db|
            db.exec("CREATE ROLE #{name} SUPERUSER LOGIN PASSWORD 'secret'")
            begin
              db.exec("ALTER ROLE #{name} SET lock_timeout = '7s'")
              address = URI.parse(url)
              address.user, address.password = name, "secret"
              own = DuckLake.open_postgres(address.to_s, schema: name)
              limit.call(own).should eq("7s")
              own.close
            ensure
              db.exec("DROP ROLE #{name}")
            end
          end
        end
      end

      it "read many rows at once, and go on after errors in between" do
        with_postgres(url) do |lake, _, _, _|
          read = ->(sql : String, kinds : String, limit : Int32) do
            found = [] of Array(SQL::Value)
            lake.backend.read do |conn|
              conn.each(sql, [1_i64, 20_000_i64], kinds) do |row|
                found << row.dup
                break if found.size == limit
              end
              # The connection is ready for other queries.
              conn.query("SELECT 5::BIGINT").should eq([[5_i64]])
            end
            found
          end
          numbers = "FROM generate_series(?::BIGINT, ?::BIGINT) n"
          rows = read.call("SELECT n, (n % 100)::INTEGER, (n % 100)::SMALLINT, CASE WHEN n > 2 THEN repeat('é', (n % 5000)::INTEGER) END, n > 1 #{numbers}", "iiisb", -1)
          rows.size.should eq(20_000)
          rows[0].should eq([1_i64, 1_i64, 1_i64, nil, false])
          rows[4998].should eq([4999_i64, 99_i64, 99_i64, "é" * 4999, true])
          rows[-1][0].should eq(20_000)
          read.call("SELECT n #{numbers}", "i", 3).size.should eq(3)
          expect_raises(DuckLakeError, "22012") { read.call("SELECT 1 / (15000 - n) #{numbers}", "i", -1) }
          expect_raises(DuckLakeError, "42P01") { read.call("SELECT n FROM nothing WHERE n > ? AND n < ?", "i", -1) }
          expect_raises(DuckLakeError, "unexpected type") { read.call("SELECT n::NUMERIC #{numbers}", "i", -1) }
          # The server ends the connection halfway, always, so it is given up in the end.
          expect_raises(DuckLakeError, "Lost the connection") do
            read.call("SELECT n, CASE WHEN n = 15000 THEN pg_terminate_backend(pg_backend_pid()) END #{numbers}", "ib", -1)
          end
          read.call("SELECT n #{numbers}", "i", -1).size.should eq(20_000)
        end
      end

      it "keep values of all types, in the database and in encrypted files" do
        with_postgres_schema(url) do |name|
          with_directory do |dir|
            with_checked_pool do |pool|
              lake = DuckLake.open_postgres(url, data_path: "#{dir}/data/", schema: name, encrypted: true, data_inlining_row_limit: 10)
              types = {"int128", "uint128", "time", "time_ns", "timetz", "uuid", "json", "interval", "blob", "variant"}
              fields = [Field.new("i", DT.int32)] + types.map { |type| Field.new(type, SQL::ColumnTypes.to_arrow(type), metadata: SQL::ColumnTypes.metadata(type)) }.to_a
              nested = DT.struct_type([Field.new("a", DT.list(Field.new("element", DT.utf8_view))), fields[1].with_name("n")])
              table = lake.create_table("main", "t", Schema.new(fields + [Field.new("nested", nested)]))
              values = [
                1, Int256.new(Int128::MIN), Int256.new(UInt128::MAX), 5_i64, 7_i64, 9_i64, Bytes.new(16, 1), "{\"a\": \"\\u0000\"}", IntervalMonthDayNano.new(1, 2, 3_000_000),
                Bytes[0, 255], SQL::Datums.of(Bytes[1, 0, 0], Bytes[12, 5]), SQL::Datums.of(SQL::Datums.of("it's", nil, "\\x"), Int256.new(-3)),
              ] of Scalar
              columns = values.map_with_index { |value, i| SQL::ScalarBuilder.build(table.schema[i].data_type, [value, i == 0 ? 2 : nil] of Scalar, pool).as(ColumnArray) }
              rows = RecordBatch.new(table.schema, columns)
              table.append([rows], pool: pool)
              rows.release
              table.data_files.should be_empty
              expected = [values, [2] of Scalar + Array(Scalar).new(values.size - 1, nil)]
              rows(table, pool).should eq(expected)
              lake.transaction(pool: pool) do |tx|
                tx.add_field("main", "t", "nested", Field.new("z", DT.int32), default: 4)
                tx.table("main", "t").delete(Pred.eq("i", 2))
              end
              lake.flush_inlined_data(pool: pool)
              values[-1] = SQL::Datums.of(SQL::Datums.of("it's", nil, "\\x"), Int256.new(-3), 4)
              lake.close
              lake = DuckLake.open_postgres(url, schema: name)
              lake.encrypted?.should be_true
              rows(lake.table("main", "t"), pool).should eq([values])
              ::File.open(lake.table("main", "t").data_files[0].path, &.read_string(4)).should eq("PARE")
              lake.close
            end
          end
        end
      end

      it "redo changes that lose a race" do
        with_postgres(url) do |lake, name, _, pool|
          lake.create_table("main", "t", schema(id: DT.int64, n: DT.int64))
          append(lake.table("main", "t"), pool, [0_i64], [0_i64])
          results = Channel(Exception?).new
          4.times do |writer|
            spawn do
              own = DuckLake.open_postgres(url, schema: name, max_retries: 1000)
              5.times do |i|
                append(own.table("main", "t"), pool, [10_i64 * writer + i + 1], [1_i64])
                own.table("main", "t").update(where: Pred.eq("id", 0_i64), pool: pool) do |batch|
                  Arrow::RecordBatch.new(schema(n: DT.int64), [Arrow::Int64Array.from_values(batch.physical_row_count.times.map { |row| batch[1].as(Arrow::Int64Array)[row].not_nil! + 1 }.to_a, pool: pool)] of Arrow::ColumnArray)
                end
              end
              own.close
              results.send(nil)
            rescue ex
              results.send(ex)
            end
          end
          4.times { results.receive.should be_nil }
          found = rows(lake.table("main", "t"), pool)
          found.size.should eq(21)
          found[0].should eq([0_i64, 20_i64])
        end
      end

      it "read again when another client dropped a table of inlined rows" do
        with_postgres(url) do |lake, name, _, pool|
          table = lake.create_table("main", "t", schema(id: DT.int64))
          append(table, pool, [1_i64])
          attempts = 0
          lake.backend.read do |conn|
            attempts += 1
            conn.query("SELECT table_name FROM ducklake_inlined_data_tables").each do |row|
              DB.open(url, &.exec("DELETE FROM #{name}.ducklake_inlined_data_tables"))
              DB.open(url, &.exec("DROP TABLE #{name}.#{row[0]}"))
              conn.query("SELECT 1 FROM #{row[0]}")
            end
          end
          attempts.should eq(2)
          expect_raises(DuckLakeError, "42P01") { lake.backend.read(&.query("SELECT 1 FROM none")) }
        end
      end

      it "reconnect, and tell when a commit may have happened" do
        with_postgres(url) do |lake, _, _, pool|
          lake.create_table("main", "t", schema(id: DT.int64))
          disconnect = ->(conn : SQL::Connection) do
            id = conn.query("SELECT pg_backend_pid()")[0][0].as(Int64)
            DB.open(url, &.scalar("SELECT pg_terminate_backend($1, 5000)", id.to_i))
          end
          attempts = 0
          lake.backend.write do |conn|
            attempts += 1
            disconnect.call(conn) if attempts == 1
            conn.exec("UPDATE ducklake_metadata SET value = value WHERE key = 'version'")
          end
          attempts.should eq(2)

          attempts = 0
          expect_raises(CommitUnknownError) do
            lake.backend.write do |conn|
              attempts += 1
              conn.exec("UPDATE ducklake_metadata SET value = value WHERE key = 'version'")
              disconnect.call(conn)
            end
          end
          attempts.should eq(1)

          attempts = 0
          lake.backend.read do |conn|
            attempts += 1
            conn.query("SELECT 1")
            disconnect.call(conn) if attempts == 1
          end
          attempts.should eq(2)
          append(lake.table("main", "t"), pool, [1_i64])
          lake.table("main", "t").row_count.should eq(1)
        end
      end

      it "leave out files by their statistics in the database, and no others" do
        with_postgres(url) do |lake, name, _, pool|
          columns = schema(i: DT.int64, u: DT.uint64, s: DT.utf8_view, d: DT.date32, at: DT.timestamp(TimeUnit::Microsecond), f: DT.float64)
          lake.create_table("main", "t", columns)
          writer = DuckLake.open_postgres(url, schema: name, data_inlining_row_limit: 0)
          day = 86_400_000_000_i64
          values = {
            [-10_i64, -9_i64], [-1_i64, 0_i64], [1_i64, 5_i64], [9_i64, 10_i64], [99_i64, 1000_i64], [nil, 7_i64], [nil, nil] of Int64?, [Int64::MIN, Int64::MAX],
          }
          values.each do |numbers|
            append(writer.table("main", "t"), pool, numbers, numbers.map { |n| n.try { |x| x < 0 ? 0_u64 : x == Int64::MAX ? UInt64::MAX : x.to_u64 } },
              numbers.map { |n| n.try { |x| x == 7 ? "ä'\\\"" : x == 1000 ? "Z" * 300 : "k#{x}" } }, numbers.map { |n| n.try(&.clamp(-800_000, 5_000_000).to_i) },
              numbers.map { |n| n.try { |x| x.clamp(-800_000_i64, 5_000_000_i64) * day + 5 } }, numbers.map(&.try(&.to_f)))
          end
          writer.close
          planned = ->(predicate : Arrow::Predicate) do
            # a new catalog knows no files yet
            fresh = DuckLake.open_postgres(url, schema: name)
            table = fresh.table("main", "t")
            first = table.plan_scan(predicates: [predicate]).files.map(&.path).sort!
            table.plan_scan(predicates: [predicate]).files.map(&.path).sort!.should eq(first)
            matching(table, pool, predicate)
            table.data_files.size.should eq(values.size)
            fresh.close
            first.size
          end
          planned.call(Pred.eq("i", 5_i64)).should eq(2)
          planned.call(Pred.gt("i", 10_i64)).should eq(2)
          planned.call(Pred.lt("i", -1_i64)).should eq(2)
          planned.call(Pred.in_list("i", [0_i64, 1000_i64])).should eq(3)
          planned.call(Pred.eq("u", UInt64::MAX)).should eq(1)
          planned.call(Pred.gte("u", 9_u64)).should eq(3)
          planned.call(Pred.eq("s", "ä'\\\"")).should eq(2)
          planned.call(Pred.gt("s", "k6")).should be < values.size
          planned.call(Pred.eq("d", 5)).should eq(2)
          planned.call(Pred.lt("d", -9)).should eq(2)
          planned.call(Pred.eq("at", day * 9 + 5)).should be < values.size
          planned.call(Pred.eq("f", 5.0)).should eq(2)
          planned.call(Pred.and(Pred.gt("i", 0_i64), Pred.lt("d", 3))).should eq(2)
          planned.call(Pred.or(Pred.eq("i", 5_i64), Pred.eq("i", 1000_i64))).should be < values.size
          planned.call(Pred.is_null("i")).should eq(2)
        end
      end

      it "are sent all files if a scan wants most of a table" do
        with_postgres(url) do |lake, _, _, pool|
          lake.create_table("main", "t", schema(i: DT.int64, d: DT.date32, s: DT.utf8_view))
          table = lake.table("main", "t")
          append(table, pool, [-50_i64, 50_i64], [10_000, 10_100], ["a", "z"])
          wide = ->(predicates : Array(Arrow::Predicate)) { lake.backend.read { |conn| SQL::FileFilter.new(table.state, predicates).wide?(conn) } }
          wide.call([Pred.gt("i", 0_i64)]).should be_true
          wide.call([Pred.gt("i", 1_i64)]).should be_false
          wide.call([Pred.gt("i", -40_i64), Pred.lt("i", 0_i64)]).should be_false
          wide.call([Pred.lt("i", 1000_i64)]).should be_true
          wide.call([Pred.gt("d", 10_010)]).should be_true
          wide.call([Pred.eq("d", 10_010)]).should be_false
          wide.call([Pred.gt("i", -40_i64), Pred.gt("d", 10_090)]).should be_false
          wide.call([Pred.gt("s", "b")]).should be_false
        end
      end

      it "take over a JSON catalog, once" do
        with_directory do |dir|
          with_checked_pool do |pool|
            json = Catalog.open(ObjectStore::LocalObjectStore.new(dir), "lake")
            json.create_schema("s")
            json.create_table("s", "t", schema(id: DT.int64))
            rows = batch(pool, schema(id: DT.int64), [1_i64, 2_i64])
            json.append_batches("s", "t", [rows], pool: pool)
            rows.release
            with_postgres_schema(url) do |name|
              lake = DuckLake.migrate_to_postgres(json, url, schema: name, pool: pool)
              rows(lake.table("s", "t"), pool).should eq([[1_i64], [2_i64]])
              expect_raises(ConflictError) { DuckLake.migrate_to_postgres(json, url, schema: name, pool: pool) }
              lake.close
            end
          end
        end
      end
    end
  end
end

# Yields the name of a new schema in the database, and drops the schema afterwards.
def with_postgres_schema(url : String, &)
  name = "ducklake_spec_#{Random::Secure.hex(6)}"
  begin
    yield name
  ensure
    DB.open(url, &.exec("DROP SCHEMA IF EXISTS #{name} CASCADE"))
  end
end

def with_postgres(url : String, &)
  with_postgres_schema(url) do |name|
    with_directory do |dir|
      with_checked_pool do |pool|
        lake = Arrow::DuckLake.open_postgres(url, data_path: "#{dir}/data/", schema: name, data_inlining_row_limit: 5)
        begin
          yield lake, name, dir, pool
        ensure
          lake.close
        end
      end
    end
  end
end
