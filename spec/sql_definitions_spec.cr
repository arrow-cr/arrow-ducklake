require "./sql_helper"

private alias Expression = Arrow::DuckLake::SQL::Expression

private def write(table, pool : Arrow::MemoryPool, schema : Arrow::Schema, *columns) : Nil
  rows = batch(pool, schema, *columns)
  begin
    table.append([rows])
  ensure
    rows.release
  end
end

private def evaluate(text : String, type : String, now : Time = Time.utc(2024, 2, 29, 12, 34, 56, nanosecond: 789_000_000)) : String?
  field = Arrow::Field.new("v", Arrow::DuckLake::SQL::ColumnTypes.to_arrow(type), metadata: Arrow::DuckLake::SQL::ColumnTypes.metadata(type))
  column = Arrow::DuckLake::SQL::Definer.column(field)
  value = Expression.new(text).evaluate(column, now)
  Arrow::DuckLake::SQL::Text.format(value, column) unless value.nil?
end

module Arrow::DuckLake
  describe "Transactions that change definitions" do
    {0, 10}.each do |inline|
      it "combine them with changes of rows, with at most #{inline} rows in the catalog database" do
        with_lake(inline: inline) do |lake, pool, _|
          table = lake.create_table("main", "t", schema(i: DT.int32, a: DT.utf8_view, n: DT.int32), partition_by: ["n"])
          append(table, pool, [1, 2, 3], ["a", "b", "c"], [0, 1, 0])
          before = lake.current_snapshot_id
          version = lake.current_snapshot.schema_version
          lake.transaction(pool: pool) do |tx|
            t = tx.table("main", "t")
            write(t, pool, schema(i: DT.int32, a: DT.utf8_view, n: DT.int32), [4], ["d"], [0])
            tx.add_column("main", "t", "x", DT.int64, default: 5)
            write(t, pool, schema(i: DT.int32, x: DT.int64), [5], [50_i64])
            tx.rename_column("main", "t", "a", "b")
            t.update({"x" => 6}, where: Pred.eq("b", "d"))
            tx.drop_column("main", "t", "b")
            tx.change_column_type("main", "t", "n", DT.int64)
            tx.set_partitioning("main", "t", ["i"])
            write(t, pool, schema(i: DT.int32), [7, 8])
            tx.set_partitioning("main", "t", [] of String)
            t.delete(Pred.eq("i", 8))
            write(t, pool, schema(i: DT.int32, n: DT.int64), [6], [1_i64 << 40])
            t.delete(Pred.eq("i", 1))
            tx.create_schema("s")
            other = tx.create_table("s", "other", schema(k: DT.int32), comment: "new")
            write(other, pool, schema(k: DT.int32), [1, 2])
            tx.add_column("s", "other", "v", DT.utf8_view, default: "x")
            other.delete(Pred.eq("k", 1))
            tx.rename_table("s", "other", "renamed")
            tx.create_view("main", "v", "SELECT 1")
            tx.create_table("main", "gone", schema(k: DT.int32))
            tx.drop_table("main", "gone")
          end
          lake.current_snapshot_id.should eq(before + 1)
          lake.current_snapshot.schema_version.should eq(version + 1)
          rows(table, pool).should eq([[2, 1_i64, 5_i64], [3, 0_i64, 5_i64], [4, 0_i64, 6_i64], [5, nil, 50_i64], [6, 1_i64 << 40, 5_i64], [7, nil, 5_i64]])
          rows(lake.table("s", "renamed"), pool).should eq([[2, "x"]])
          lake.table_names("main").should eq(["t"])
          rows(table.at_snapshot(before), pool).should eq([[1, "a", 0], [2, "b", 1], [3, "c", 0]])
          query(lake, "SELECT count(*) FROM ducklake_data_file WHERE partition_id NOT IN (SELECT partition_id FROM ducklake_partition_info)").should eq([[0_i64]])
          # nothing is left of what the transaction made and dropped
          query(lake, "SELECT count(*) FROM ducklake_table WHERE table_name = 'gone' OR table_name = 'other'").should eq([[0_i64]])
          query(lake, "SELECT count(*) FROM ducklake_column WHERE begin_snapshot = end_snapshot").should eq([[0_i64]])
          matching(table, pool, Pred.gt("n", 5_i64)).size.should eq(1)
          table.statistics.row_count.should eq(6)
          append(lake.table("s", "renamed"), pool, [3], ["y"])
          lake.flush_inlined_data(pool: pool)
          lake.merge_adjacent_files(pool: pool)
          rows(table, pool).size.should eq(6)
        end
      end
    end

    it "change nothing after a failure, and leave no files" do
      with_lake do |lake, pool, dir|
        table = lake.create_table("main", "t", schema(i: DT.int32))
        append(table, pool, [1])
        before = lake.current_snapshot_id
        files = Dir.glob("#{dir}/data/**/*.parquet")
        expect_raises(AlreadyExistsError) do
          lake.transaction(pool: pool) do |tx|
            tx.add_column("main", "t", "x", DT.int32)
            write(tx.create_table("main", "u", schema(k: DT.int32)), pool, schema(k: DT.int32), [1, 2])
            tx.create_table("main", "T", schema(k: DT.int32))
          end
        end
        {lake.current_snapshot_id, lake.table_names("main"), table.columns.map(&.name)}.should eq({before, ["t"], ["i"]})
        Dir.glob("#{dir}/data/**/*.parquet").should eq(files)
        # a failed change does not end the transaction
        lake.transaction(pool: pool) do |tx|
          expect_raises(NotFoundError) { tx.drop_column("main", "t", "z") }
          tx.add_column("main", "t", "x", DT.int32)
          expect_raises(DuckLakeError) { tx.set_partitioning("main", "t", ["nothing"]) }
        end
        table.columns.map(&.name).should eq(["i", "x"])
      end
    end

    it "can forbid null values only if there are none" do
      with_lake(inline: 5) do |lake, pool, _|
        table = lake.create_table("main", "t", schema(i: DT.int32, v: DT.int32))
        append(table, pool, [1, 2], [nil, 1])
        expect_raises(Arrow::SchemaError, "null values") { lake.transaction(pool: pool, &.set_not_null("main", "t", "v")) }
        lake.transaction(pool: pool) do |tx|
          t = tx.table("main", "t")
          t.update({"v" => 0}, where: Pred.is_null("v"))
          tx.set_not_null("main", "t", "v")
          expect_raises(Arrow::SchemaError) { write(t, pool, schema(i: DT.int32, v: DT.int32), [3], [nil]) }
        end
        table.columns[1].nullable?.should be_false
        rows(table, pool).should eq([[1, 0], [2, 1]])
      end
    end

    it "run again when others commit something else, and fail when they change the same" do
      with_lake do |lake, pool, dir|
        table = lake.create_table("main", "t", schema(i: DT.int32))
        lake.create_table("main", "u", schema(i: DT.int32))
        append(table, pool, [1])
        other = Arrow::DuckLake.open_sqlite("#{dir}/lake.sqlite", max_retries: 0, data_inlining_row_limit: 0)
        begin
          # others create a table and append, which takes the identifiers the transaction expected
          other.transaction(pool: pool) do |tx|
            write(tx.create_table("main", "mine", schema(k: DT.int32), partition_by: ["k"]), pool, schema(k: DT.int32), [7])
            tx.add_column("main", "u", "x", DT.int32, default: 1)
            lake.create_table("main", "theirs", schema(k: DT.int32), partition_by: ["k"])
            append(table, pool, [2])
          end
          rows(lake.table("main", "mine"), pool).should eq([[7]])
          lake.table("main", "u").columns.map(&.name).should eq(["i", "x"])
          query(lake, "SELECT count(DISTINCT table_id), count(*) FROM ducklake_table").should eq([[4_i64, 4_i64]])
          query(lake, "SELECT count(*) FROM ducklake_data_file f JOIN ducklake_partition_info p ON p.partition_id = f.partition_id AND p.table_id = f.table_id").should eq([[1_i64]])

          conflicts = {
            "altered twice"    => {->(tx : SQL::Transaction) { tx.add_column("main", "t", "a", DT.int32) }, -> { lake.add_column("main", "t", "b", DT.int32) }},
            "dropped"          => {->(tx : SQL::Transaction) { tx.add_column("main", "u", "a", DT.int32) }, -> { lake.drop_table("main", "u") }},
            "same name"        => {->(tx : SQL::Transaction) { tx.create_table("main", "new", schema(k: DT.int32)); 0_i64 }, -> { lake.create_view("main", "NEW", "SELECT 1") }},
            "schema not empty" => {->(tx : SQL::Transaction) { tx.create_schema("s1"); tx.drop_schema("empty") }, -> { lake.create_table("empty", "x", schema(k: DT.int32)); 0_i64 }},
            "rows of a type"   => {->(tx : SQL::Transaction) { write(tx.table("main", "t"), pool, schema(i: DT.int32), [9]); tx.create_schema("s2") }, -> { lake.rename_column("main", "t", "i", "j") }},
            "recreated"        => {->(tx : SQL::Transaction) { tx.add_column("main", "mine", "a", DT.int32) }, -> { lake.drop_table("main", "mine"); lake.create_table("main", "mine", schema(k: DT.int32)); 0_i64 }},
          }
          lake.create_schema("empty")
          conflicts.each do |name, (mine, theirs)|
            expect_raises(ConflictError) do
              other.transaction(pool: pool) do |tx|
                mine.call(tx)
                theirs.call
              end
              fail "no conflict: #{name}"
            end
          end
          lake.schema_names.sort.should eq(["empty", "main"])
        ensure
          other.close
        end
      end
    end

    it "store the changes as DuckDB does" do
      with_lake(inline: 5) do |lake, pool, _|
        lake.create_table("main", "t", schema(i: DT.int32))
        lake.transaction(pool: pool) do |tx|
          tx.add_column("main", "t", "x", DT.int32)
          tx.create_schema("s")
          write(tx.create_table("s", "u", schema(k: DT.int32)), pool, schema(k: DT.int32), [1])
          write(tx.table("main", "t"), pool, schema(i: DT.int32), (0...9).to_a)
        end
        lake.current_snapshot.changes_made.to_s.split(',').sort!.should eq(
          [%(altered_table:1), %(created_schema:"s"), %(created_table:"s"."u"), %(inlined_insert:3), %(inserted_into_table:1)])
      end
    end
  end

  describe Expression do
    it "evaluates defaults as DuckDB does" do
      {
        {"(1 + (2 * 3))", "int32"} => "7", {"(7 / 2)", "float64"} => "3.5", {"(7 // 2)", "varchar"} => "3", {"(2.5 * 0.5)", "varchar"} => "1.25", {"((-7) % 3)", "int64"} => "-1",
        {"('a' || 'It''s')", "varchar"} => "aIt's", {"concat('a', 1, NULL)", "varchar"} => "a1", {"upper('é')", "varchar"} => "É", {"length('héé')", "int64"} => "3",
        {"CASE  WHEN ((1 > 2)) THEN (1) ELSE 2 END", "int32"} => "2", {"COALESCE(NULL, 3)", "int32"} => "3", {"((true AND NULL) IS NULL)", "boolean"} => "true", {"(NOT (1 = 1.0))", "boolean"} => "false",
        {"now()", "timestamptz"} => "2024-02-29 12:34:56.789+00", {"current_timestamp", "timestamp"} => "2024-02-29 12:34:56.789", {"today()", "date"} => "2024-02-29",
        {"(now() + to_days(CAST(trunc(CAST(1 AS DOUBLE)) AS INTEGER)))", "timestamptz"} => "2024-03-01 12:34:56.789+00", {"(CAST('2024-01-31' AS DATE) + to_months(1))", "date"} => "2024-02-29",
        {"date_trunc('month', now())", "date"} => "2024-02-01", {"'2024-01-01'", "date"} => "2024-01-01", {"round(2.5)", "decimal(5,2)"} => "3.00", {"(1 / 0)", "float64"} => "inf",
        {"NULL", "int32"} => nil, {"(1 + NULL)", "int32"} => nil, {"'{\"a\": 1}'", "json"} => "{\"a\": 1}", {"(170141183460469231731687303715884105 * 1)", "int128"} => "170141183460469231731687303715884105",
      }.each { |(text, type), expected| {text, evaluate(text, type)}.should eq({text, expected}) }
      column = SQL::Definer.column(Field.new("v", DT.struct_type([Field.new("a", DT.int32), Field.new("l", DT.list(DT.utf8_view))])))
      Expression.new("struct_pack(l := list_value('x', 1), a := 2)").evaluate(column).to_s.should eq(%([2, ["x", "1"]]))
      Expression.new("uuid()").volatile?.should be_true
      evaluate("uuid()", "uuid").should_not eq(evaluate("uuid()", "uuid"))
      evaluate("random()", "float64").not_nil!.to_f.should be_close(0.5, 0.5)
    end

    it "refuses others" do
      ["nextval('q')", "md5('a')", "(SELECT 1)", "x", "1 +", "'open", "(2 ** 3)", "now(1)", "CAST(1 AS wat)", "", "((1)", "1 2", "main.now()", "(" * 5000 + "1" + ")" * 5000, "1" + "+1" * 5000, "\xFF"].each do |text|
        expect_raises(Arrow::UnsupportedError, "only DuckDB can evaluate") { Expression.new(text) }
      end
      nested = "1"
      30.times { nested = "COALESCE(#{nested}, #{nested.size > 1000 ? 1 : nested})" }
      expect_raises(Arrow::UnsupportedError) { evaluate(nested, "int32"); evaluate("now(1)", "int32") }
      {"(1 // 0)" => "int32", "300" => "uint8", "'x'" => "int32", "'{'" => "json", "(9999999999999999999999999999999999999 * 99999)" => "varchar"}.each do |text, type|
        expect_raises(Arrow::Error) { evaluate(text, type) }
      end
    end

    it "fills missing columns when rows are appended or merged" do
      with_lake do |lake, pool, _|
        fields = schema(i: DT.int32, at: DT.timestamp(TimeUnit::Microsecond, "UTC"), id: DT.fixed_size_binary(16), n: DT.int32)
        columns = fields.fields.map { |field| field.name == "id" ? Field.new("id", field.data_type, metadata: SQL::ColumnTypes.metadata("uuid")) : field }
        table = lake.create_table("main", "t", Schema.new(columns))
        lake.set_column_default_expression("main", "t", "at", "now()")
        lake.set_column_default_expression("main", "t", "id", "uuid()")
        lake.set_column_default_expression("main", "t", "n", "(6 * 7)")
        rows = batch(pool, schema(i: DT.int32), [1, 2])
        table.append([rows], pool: pool)
        rows.release
        rows = batch(pool, schema(i: DT.int32), [2, 3])
        table.upsert([rows], on: ["i"], pool: pool).inserted.should eq(1)
        rows.release
        found = rows(table, pool)
        found.map(&.[3]).should eq([42, 42, 42])
        found.map(&.[2]).uniq!.size.should eq(3)
        found[0][1].should eq(found[1][1])
        (Time.utc - Time.unix_ms(found[0][1].as(Int64) // 1000)).should be_close(0.seconds, 60.seconds)
        lake.set_column_default_expression("main", "t", "n", "nextval('q')")
        rows = batch(pool, schema(i: DT.int32), [9])
        expect_raises(Arrow::UnsupportedError, "nextval") { table.append([rows], pool: pool) }
        rows.release
      end
    end
  end

  describe "The data path" do
    it "must be that of the catalog, unless it is overridden" do
      with_directory do |dir|
        path = "#{dir}/lake.sqlite"
        Arrow::DuckLake.open_sqlite(path, data_path: "#{dir}/data").close
        ["#{dir}/data", "#{dir}/data/", "file://#{dir}/data/", "#{dir}/x/../data/", nil].each do |same|
          Arrow::DuckLake.open_sqlite(path, data_path: same).close
        end
        ["#{dir}/dat/", "s3://bucket/data/", "data/"].each do |other|
          expect_raises(ArgumentError, "is not that of the catalog") { Arrow::DuckLake.open_sqlite(path, data_path: other) }
        end
        moved = Arrow::DuckLake.open_sqlite(path, data_path: "#{dir}/moved/", override_data_path: true)
        moved.storage.data_path.should eq("#{dir}/moved/")
        moved.close
      end
    end
  end

  describe "Views" do
    it "show their SQL, but cannot be read" do
      with_lake do |lake, _, _|
        lake.create_view("main", "v", "SELECT 42 AS answer")
        lake.list_views("main").map(&.sql).should eq(["SELECT 42 AS answer"])
        expect_raises(NotFoundError, "main.v is a DuckLake view, not a table. Its query is duckdb SQL, which only a query engine such as DuckDB can run: SELECT 42 AS answer") { lake.table("main", "v") }
        lake.table?("main", "v").should be_nil
        expect_raises(NotFoundError, "is a DuckLake view") { lake.drop_table("main", "v") }
      end
    end
  end
end
