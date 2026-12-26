require "./sql_helper"

module Arrow::DuckLake
  describe "Lakes made by DuckDB" do
    it "reads every snapshot of a lake with all kinds of objects" do
      with_directory do |dir|
        with_checked_pool do |pool|
          lake = Arrow::DuckLake.open_sqlite(restore("duckdb-1.1", dir), data_path: "#{dir}/data/", override_data_path: true)
          expect_same(lake, "duckdb-1.1", pool)
          lake.schema_names.sort.should eq(["main", "s", "s.inner"])
          lake.list_views("main").map { |view| {view.name, view.column_aliases} }.should eq([{"v", ["a"]}])
          lake.list_macros("main").map(&.name).should eq(["plus"])
          lake.table_tags("main", "events").should eq({"comment" => "All events"})
          lake.table_tags("main", "events", column: "price").should eq({"comment" => "in euros"})
          lake.options("main", "parts")["data_inlining_row_limit"].should eq("0")
          events = lake.table("main", "events")
          events.columns.find!(&.name.==("extra")).default_value.should eq("42")
          events.columns.map(&.name).should_not contain("name")
          matching(events, pool, Pred.eq("label", "n3")).size.should eq(1)
          matching(events, pool, Pred.gt("f", 4.5)).size.should eq(4) # with NaN
          matching(events, pool, Pred.is_null("price")).size.should eq(2)
          parts = lake.table("main", "parts")
          parts.plan_scan(predicates: [Pred.eq("k", "a")]).files.size.should eq(3)
          matching(parts, pool, Pred.eq("k", "a")).size.should eq(8)
          lake.close
        end
      end
    end

    it "changes such a lake and keeps its history" do
      with_directory do |dir|
        with_checked_pool do |pool|
          path = restore("duckdb-1.1", dir)
          lake = Arrow::DuckLake.open_sqlite(path, data_path: "#{dir}/data/", override_data_path: true)
          events, parts = lake.table("main", "events"), lake.table("main", "parts")
          before = events.row_count
          events.delete(Pred.in_list("id", [0_i64, 100_i64, 22_i64]), pool: pool).deleted.should eq(3)
          events.update({"label" => "changed"}, where: Pred.eq("id", 1_i64), pool: pool).updated.should eq(1)
          events.row_count.should eq(before - 3)
          matching(events, pool, Pred.eq("label", "changed")).size.should eq(1)
          parts.delete(Pred.lt("v", 12), pool: pool)
          count = parts.row_count
          expect_same(lake, "duckdb-1.1", pool)
          lake.flush_inlined_data(pool: pool)
          lake.merge_adjacent_files(pool: pool)
          lake.rewrite_data_files(delete_threshold: 0.0, pool: pool)
          expect_same(lake, "duckdb-1.1", pool)
          {events.row_count, parts.row_count}.should eq({before - 3, count})
          lake.close
          integrity(path).should eq("ok")
        end
      end
    end

    {"ducklake-0.1" => "0.1", "ducklake-0.3" => "0.3", "ducklake-0.4" => "0.4"}.each do |name, version|
      it "upgrades a catalog of version #{version} when asked" do
        with_directory do |dir|
          with_checked_pool do |pool|
            path = restore(name, dir)
            expect_raises(Arrow::UnsupportedError, "migrate: true") { Arrow::DuckLake.open_sqlite(path, data_path: "#{dir}/data/", override_data_path: true) }
            lake = Arrow::DuckLake.open_sqlite(path, data_path: "#{dir}/data/", override_data_path: true, migrate: true)
            lake.version.should eq("1.1")
            expect_same(lake, name, pool)
            layout = SQL::Layout::TABLES.map { |table, columns| {table, columns.map(&.[0]).to_set} }.to_h
            layout.each { |table, columns| lake.backend.read(&.column_names(table)).to_set.should eq(columns) }
            table = lake.table("main", "test")
            lake.add_column("main", "test", "added", DT.int32, default: 5)
            before = table.row_count
            rows = batch(pool, schema(added: DT.int32), [1])
            table.append([rows], pool: pool)
            rows.release
            matching(table, pool, Pred.eq("added", 1)).size.should eq(1)
            table.row_count.should eq(before + 1)
            lake.close
            # Now it opens as any other.
            Arrow::DuckLake.open_sqlite(path, data_path: "#{dir}/data/", override_data_path: true).close
          end
        end
      end
    end

    it "reads a catalog of version 1.0 with cumulative delete files as it is" do
      with_directory do |dir|
        with_checked_pool do |pool|
          path = restore("ducklake-1.0", dir)
          lake = Arrow::DuckLake.open_sqlite(path, data_path: "#{dir}/data/", override_data_path: true)
          lake.version.should eq("1.0")
          expect_same(lake, "ducklake-1.0", pool)
          expect_raises(Arrow::UnsupportedError, "migrate: true") { lake.create_schema("b", parent: "main") }
          lake.close
          lake = Arrow::DuckLake.open_sqlite(path, data_path: "#{dir}/data/", override_data_path: true, migrate: true)
          lake.version.should eq("1.1")
          %w(t n s).each do |name|
            table = lake.table("main", name)
            count = table.row_count
            table.delete(Pred.is_not_null(table.columns[0].name), pool: pool).deleted.should eq(count)
            table.row_count.should eq(0)
          end
          expect_same(lake, "ducklake-1.0", pool)
          lake.close
        end
      end
    end
  end
end
