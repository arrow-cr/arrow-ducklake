require "./sql_helper"

module Arrow::DuckLake
  describe SQL::Catalog do
    it "creates the tables of the DuckLake specification" do
      with_lake do |lake, _, dir|
        lake.version.should eq("1.1")
        lake.current_snapshot_id.should eq(0)
        lake.schema_names.should eq(["main"])
        tables = DB.open("sqlite3://#{dir}/lake.sqlite", &.query_all("SELECT name FROM sqlite_master WHERE type = 'table'", as: String))
        tables.to_set.should eq(SQL::Layout::TABLES.keys.to_set)
        SQL::Layout::TABLES.each_key { |name| lake.read_metadata_table(name).release }
      end
    end

    it "creates, renames and drops tables, and keeps their history" do
      with_lake do |lake, pool, _|
        columns = schema(id: DT.int64, name: DT.utf8_view)
        lake.create_table("main", "a", columns, comment: "first")
        expect_raises(AlreadyExistsError) { lake.create_table("main", "A", columns) }
        lake.create_table("main", "a", columns, if_not_exists: true).table_name.should eq("a")
        append(lake.table("main", "a"), pool, [1_i64], ["x"])
        before = lake.current_snapshot_id
        lake.rename_table("main", "a", "b")
        lake.table_names("main").should eq(["b"])
        lake.table_names("main", before).should eq(["a"])
        lake.table_tags("main", "b").should eq({"comment" => "first"})
        rows(lake.table("main", "b"), pool).should eq([[1_i64, "x"]])
        lake.drop_table("main", "b")
        lake.table?("main", "b").should be_nil
        expect_raises(NotFoundError) { lake.table("main", "b") }
        rows(lake.table_at_snapshot("main", "a", before), pool).should eq([[1_i64, "x"]])
        lake.snapshots.map(&.changes_made).last.should eq("dropped_table:1")
      end
    end

    it "tells nested schemas from schemas with a dot in their name" do
      with_lake do |lake, _, _|
        lake.create_schema("a")
        lake.create_schema("b", parent: "a").names.should eq(["a", "b"])
        lake.create_table("a.b", "inner", schema(x: DT.int32))
        lake.create_schema("a.b")
        expect_raises(ArgumentError, "ambiguous") { lake.list_tables("a.b") }
        lake.table_names(%("a"."b")).should eq(["inner"])
        lake.table_names(%("a.b")).should be_empty
        expect_raises(ConflictError, "not empty") { lake.drop_schema(%("a"."b")) }
        lake.drop_schema("a", cascade: true)
        lake.schema_names.sort.should eq(["a.b", "main"])
        expect_raises(AlreadyExistsError) { lake.create_schema("MAIN") }
      end
    end

    it "keeps views, macros and tags" do
      with_lake do |lake, _, _|
        lake.create_table("main", "t", schema(id: DT.int64))
        lake.create_view("main", "v", "SELECT id FROM t", ["the id"])
        lake.set_view_tag("main", "v", "comment", "a view")
        expect_raises(AlreadyExistsError) { lake.create_view("main", "t", "SELECT 1") }
        lake.create_view("main", "v", "SELECT 2", ["a", %(b"c)], or_replace: true)
        lake.rename_view("main", "v", "w")
        view = lake.list_views("main")[0]
        {view.name, view.sql, view.column_aliases}.should eq({"w", "SELECT 2", ["a", %(b"c)]})
        # The form that DuckDB can parse
        query(lake, "SELECT column_aliases FROM ducklake_view WHERE end_snapshot IS NULL")[0][0].should eq(%("a","b""c"))
        lake.drop_view("main", "w")
        lake.list_views("main").should be_empty

        parameters = [SQL::MacroParameter.new("a"), SQL::MacroParameter.new("b", type: "BIGINT", default_value: "1", default_value_type: "decimal(5, 2)")]
        lake.create_macro("main", "plus", [SQL::MacroImplementation.new("a + b", parameters: parameters)])
        macro_info = lake.list_macros("main")[0]
        macro_info.implementations[0].parameters.map { |parameter| {parameter.type, parameter.default_value_type} }.should eq([{"unknown", "unknown"}, {"int64", "decimal(5,2)"}])
        # DuckDB would refuse to load any macro of the lake
        expect_raises(ArgumentError, "parameter") do
          lake.create_macro("main", "bad", [SQL::MacroImplementation.new("a", parameters: [SQL::MacroParameter.new("a", type: "nonsense")])])
        end
        lake.create_macro("main", "tables", [SQL::MacroImplementation.new("SELECT 1")], table: true)
        lake.drop_macro("main", "plus")
        lake.list_macros("main").map { |info| {info.name, info.table_macro} }.should eq([{"tables", true}])

        lake.set_table_tag("main", "t", "comment", "c", column: "id")
        lake.table_tags("main", "t", column: "id").should eq({"comment" => "c"})
        lake.set_table_tag("main", "t", "comment", nil, column: "id")
        lake.table_tags("main", "t", column: "id").should be_empty
      end
    end

    it "evolves columns by their permanent identifiers" do
      with_lake do |lake, pool, _|
        lake.create_table("main", "t", schema(id: DT.int64, a: DT.int32, b: DT.utf8_view), defaults: {"b" => "new"})
        table = lake.table("main", "t")
        append(table, pool, [1_i64], [10], ["x"])
        first = lake.current_snapshot_id
        table.rename_column("a", "b2")
        table.rename_column("b", "a")
        table.add_column("c", DT.int16, default: 7)
        table.change_column_type("b2", DT.int64)
        table.drop_column("a")
        table.add_column("a", DT.float32)
        rows(table, pool).should eq([[1_i64, 10_i64, 7_i16, nil]])
        append(table, pool, [2_i64], [5_000_000_000], [nil], [0.5_f32])
        rows(table, pool).should eq([[1_i64, 10_i64, 7_i16, nil], [2_i64, 5_000_000_000, nil, 0.5_f32]])
        rows(table.at_snapshot(first), pool).should eq([[1_i64, 10, "x"]])
        table.columns.map { |column| {column.name, column.column_id} }.should eq([{"id", 1}, {"b2", 2}, {"c", 4}, {"a", 5}])
        expect_raises(Arrow::Error) { table.change_column_type("b2", DT.int32) }
        expect_raises(AlreadyExistsError) { table.add_column("ID", DT.int32) }
        expect_raises(NotFoundError) { table.drop_column("nope") }
        matching(table, pool, Pred.eq("c", 7_i64)).size.should eq(1)
        matching(table, pool, Pred.is_null("a")).size.should eq(1)
      end
    end

    it "checks NOT NULL and sets defaults" do
      with_lake do |lake, pool, _|
        lake.create_table("main", "t", Arrow::Schema.new([Arrow::Field.new("id", DT.int64, nullable: false), Arrow::Field.new("v", DT.int32)]))
        table = lake.table("main", "t")
        nulls = batch(pool, schema(id: DT.int64, v: DT.int32), [nil], [1])
        expect_raises(Arrow::Error, "id") { table.append([nulls], pool: pool) }
        nulls.release
        append(table, pool, [1_i64], [nil])
        expect_raises(Arrow::Error) { lake.set_not_null("main", "t", "v", pool: pool) }
        lake.drop_not_null("main", "t", "id")
        append(table, pool, [nil], [1])
        lake.set_column_default("main", "t", "v", 3)
        lake.set_column_default_expression("main", "t", "id", "random()")
        table.columns.map { |column| {column.default_value, column.default_value_type} }.should eq([{"random()", "expression"}, {"3", "literal"}])
        only = batch(pool, schema(id: DT.int64), [5_i64])
        table.append([only], pool: pool)
        only.release
        matching(table, pool, Pred.eq("id", 5_i64)).should eq([[5_i64, 3]])
      end
    end

    it "reads the lake as of a time and lists what happened" do
      with_lake do |lake, pool, _|
        lake.create_table("main", "t", schema(id: DT.int64))
        table = lake.table("main", "t")
        append(table, pool, [1_i64])
        sleep 5.milliseconds
        time = Time.utc.to_unix_ms
        sleep 5.milliseconds
        lake.with(author: "me", message: "two", extra_info: "{}").table("main", "t").delete(Pred.eq("id", 1_i64), pool: pool)
        rows(table, pool).should be_empty
        rows(table.as_of(time), pool).should eq([[1_i64]])
        rows(lake.table_as_of("main", "t", time), pool).should eq([[1_i64]])
        table.snapshot_history.map(&.operation).should eq(["create", "append", "delete"])
        last = lake.current_snapshot
        {last.author, last.commit_message, last.commit_extra_info}.should eq({"me", "two", "{}"})
        expect_raises(NotFoundError) { table.at_snapshot(99) }
        expect_raises(Arrow::Error) { append(table.at_snapshot(1), pool, [2_i64]) }
      end
    end

    it "applies options of the lake, a schema and a table" do
      with_lake(inline: nil) do |lake, pool, dir|
        lake.create_table("main", "t", schema(id: DT.int64))
        lake.set_option("parquet_compression", "zstd")
        lake.set_option("data_inlining_row_limit", 5, schema: "main")
        lake.set_option("hive_file_pattern", false, table: "t")
        lake.options("main", "t").select("parquet_compression", "data_inlining_row_limit", "hive_file_pattern")
          .should eq({"parquet_compression" => "zstd", "data_inlining_row_limit" => "5", "hive_file_pattern" => "false"})
        expect_raises(ArgumentError) { lake.set_option("no_such_option", 1) }
        table = lake.table("main", "t")
        append(table, pool, [1_i64])
        table.data_files.should be_empty
        append(table, pool, (0_i64...10_i64).to_a)
        table.data_files.size.should eq(1)
        Dir.glob("#{dir}/data/**/*.parquet").size.should eq(1)
      end
    end

    it "takes an empty age as none, so that nothing is removed too early" do
      with_lake do |lake, pool, dir|
        lake.create_table("main", "t", schema(id: DT.int64))
        table = lake.table("main", "t")
        2.times { append(table, pool, (0_i64...20_i64).to_a) }
        table.delete
        {"expire_older_than", "delete_older_than"}.each { |name| lake.set_option(name, "") }
        ::File.write(stray = "#{dir}/data/main/t/ducklake-of-a-running-writer.parquet", "")
        expect_raises(ArgumentError, "expire_older_than") { lake.expire_snapshots }
        lake.checkpoint
        lake.snapshots.size.should be >= 5
        ::File.exists?(stray).should be_true
        lake.cleanup_old_files.should be_empty
        lake.set_option("expire_older_than", "0 seconds")
        lake.checkpoint
        lake.snapshots.size.should eq(1)
      end
    end

    it "takes ages in the forms of DuckDB" do
      now = Time.utc(2024, 3, 31, 12)
      {
        "1 month" => Time.utc(2024, 2, 29, 12), "7d" => Time.utc(2024, 3, 24, 12), "1 year" => Time.utc(2023, 3, 31, 12),
        "1.5 days" => Time.utc(2024, 3, 30), "2 hrs 30 mins" => Time.utc(2024, 3, 31, 9, 30), "1 day 01:00:00" => Time.utc(2024, 3, 30, 11),
        "1 week 2 days" => Time.utc(2024, 3, 22, 12), "0 seconds" => now,
      }.each { |text, time| Arrow::DuckLake::SQL.ago(text, now).should eq(time) }
      with_lake do |lake, _, _|
        {"soon", "1 day 2", "100000 years", "-3 days", "3 days ago", "1 month -40 days"}.each do |text|
          expect_raises(ArgumentError) { lake.set_option("delete_older_than", text) }
        end
        expect_raises(ArgumentError) { lake.set_option("parquet_compression_level", 23) }
      end
    end

    it "leaves tables without auto_compact as they are" do
      with_lake do |lake, pool, dir|
        {"a", "b"}.each do |name|
          lake.create_table("main", name, schema(id: DT.int64))
          2.times { append(lake.table("main", name), pool, (0_i64...20_i64).to_a) }
        end
        lake.set_option("auto_compact", false, table: "a")
        lake.merge_adjacent_files
        lake.merge_adjacent_files("main", "a").files_processed.should eq(0)
        {"a", "b"}.map { |name| lake.table("main", name).data_files.size }.should eq({2, 1})
        ::File.write(stray = "#{dir}/data/stray.parquet", "")
        lake.set_option("auto_compact", false)
        lake.delete_orphaned_files(older_than: Time.utc + 1.day).should be_empty
        lake.set_option("auto_compact", true)
        lake.delete_orphaned_files(older_than: Time.utc + 1.day).map { |path| ::File.basename(path) }.should eq(["stray.parquet"])
        ::File.exists?(stray).should be_false
      end
    end

    it "writes files with the options for Parquet" do
      with_lake do |lake, pool, dir|
        lake.create_table("main", "t", schema(id: DT.int64))
        table = lake.table("main", "t")
        lake.set_option("parquet_row_group_size", "18446744073709551615")
        {"brotli" => "Brotli", "lz4" => "Lz4", "lz4_raw" => "Lz4Raw", "gzip" => "Gzip", "snappy" => "Snappy", "uncompressed" => "Uncompressed", "zstd" => "Zstd"}.each do |name, codec|
          lake.set_option("parquet_compression", name)
          lake.set_option("parquet_row_group_size_bytes", 1000) if name == "zstd"
          known = Dir.glob("#{dir}/data/**/*.parquet")
          append(table, pool, (0_i64...500_i64).to_a)
          file = (Dir.glob("#{dir}/data/**/*.parquet") - known)[0]
          groups = Arrow::DuckLake::SQL::Footer.read(::File.read(file).to_slice).metadata.row_groups
          groups[0].columns[0].codec.to_s.should eq(codec)
          groups.map(&.num_rows).should eq(name == "zstd" ? [125, 125, 125, 125] : [500])
        end
        rows(table, pool).size.should eq(3500)
      end
    end

    it "implements the interfaces of arrow-dataset" do
      with_lake do |lake, pool, _|
        lake.create_table("main", "t", schema(id: DT.int64))
        catalog = lake.as(Arrow::Dataset::Catalog)
        catalog.list_namespaces.should eq([["main"]])
        catalog.list_tables(["main"]).should eq(["t"])
        catalog.table_exists?(["main"], "t").should be_true
        catalog.table_exists?(["nope"], "t").should be_false
        table = catalog.open_table(["main"], "t").as(Arrow::Dataset::WritableTable)
        rows = batch(pool, schema(id: DT.int64), [1_i64])
        table.append([rows], pool: pool)
        rows.release
        catalog.drop_table(["main"], "t")
        catalog.list_tables(["main"]).should be_empty
      end
    end

    it "refuses types it cannot store" do
      with_lake do |lake, _, _|
        expect_raises(Arrow::UnsupportedError) { lake.create_table("main", "t", schema(a: DT.duration(Arrow::TimeUnit::Second))) }
        expect_raises(ArgumentError) { lake.create_table("main", "t", schema(a: DT.int32), partition_by: ["bucket(0,a)"]) }
        lake.table_names("main").should be_empty
        lake.current_snapshot_id.should eq(0)
      end
    end
  end

  describe ".open" do
    it "takes the locations that DuckDB attaches" do
      with_directory do |dir|
        Arrow::DuckLake.open("ducklake:sqlite:#{dir}/a.sqlite", data_path: "#{dir}/a/").close
        Arrow::DuckLake.open("#{dir}/a.sqlite").tap { |lake| lake.storage.data_path.should eq("#{dir}/a/") }.close
        expect_raises(NotFoundError) { Arrow::DuckLake.open("sqlite:#{dir}/none.sqlite", create: false) }
        store = ::ObjectStore::MemoryObjectStore.new
        lake = Arrow::DuckLake.open("sqlite:#{dir}/b.sqlite", data_path: "s3://bucket/b/", store: store, encrypted: true, data_inlining_row_limit: 0)
        lake.encrypted?.should be_true
        with_checked_pool do |pool|
          append(lake.create_table("main", "t", schema(id: DT.int64)), pool, [1_i64])
          rows(lake.table("main", "t"), pool).should eq([[1_i64]])
        end
        store.list("b/").size.should eq(1)
        lake.close
        ::File.exists?("#{dir}/none.sqlite").should be_false
      end
    end

    it "explains what it cannot open" do
      with_directory do |dir|
        ::File.write("#{dir}/lake.db", Bytes.new(8) + "DUCK".to_slice + Bytes.new(4096))
        expect_raises(Arrow::UnsupportedError, "is a DuckDB database") { Arrow::DuckLake.open("#{dir}/lake.db") }
        expect_raises(Arrow::UnsupportedError, "is a DuckDB database") { Arrow::DuckLake.open("sqlite:#{dir}/lake.db") }
        expect_raises(Arrow::UnsupportedError, "MySQL") { Arrow::DuckLake.open("mysql:host=x") }
        expect_raises(ArgumentError, "migrate_to_sqlite") { Arrow::DuckLake.open(dir) }
        ::File.write("#{dir}/other.sqlite", "not a database at all, but long enough to have a header")
        expect_raises(Arrow::Error) { Arrow::DuckLake.open("sqlite:#{dir}/other.sqlite") }
        DB.open("sqlite3://#{dir}/plain.sqlite", &.exec("CREATE TABLE x(a)"))
        expect_raises(NotFoundError) { Arrow::DuckLake.open("sqlite:#{dir}/plain.sqlite", create: false) }
      end
    end

    it "refuses versions from the future" do
      with_directory do |dir|
        Arrow::DuckLake.open_sqlite("#{dir}/a.sqlite").close
        DB.open("sqlite3://#{dir}/a.sqlite", &.exec("UPDATE ducklake_metadata SET value = '2.0' WHERE key = 'version'"))
        expect_raises(Arrow::UnsupportedError, "2.0") { Arrow::DuckLake.open_sqlite("#{dir}/a.sqlite") }
      end
    end
  end
end
