require "./sql_helper"

module Arrow::DuckLake
  describe MetadataDelta do
    it "writes only what changed, and finds every version again" do
      store = ObjectStore::MemoryObjectStore.new
      catalog = Catalog.open(store, "lake")
      catalog.create_schema("s")
      catalog.create_table("s", "t", schema(id: DT.int64))
      with_checked_pool do |pool|
        rows = batch(pool, schema(id: DT.int64), [1_i64])
        sizes = (0...200).map do
          catalog.append_batches("s", "t", [rows], pool: pool)
          store.list("lake").select(&.matches?(/ducklake_metadata\.v/)).max.try { |path| store.get(path).size }.not_nil!
        end
        rows.release
        # Half of the versions hold a single commit, whatever the number of files is.
        sizes.sort[100].should be < 3000
        sizes[100..].sum.should be < sizes.max * 12
        reopened = Catalog.open(store, "lake")
        reopened.table("s", "t").data_files.map(&.path).should eq(catalog.table("s", "t").data_files.map(&.path))
        rows_of(reopened.table("s", "t").read_batches(pool: pool)).size.should eq(200)
        # Another catalog that was opened before catches up from any version
        reopened.table("s", "t").rename_column("id", "key")
        catalog.reload
        catalog.table("s", "t").columns.map(&.column_name).should eq(["key"])
        reopened.expire_snapshots(reopened.current_snapshot_id)
        catalog.reload
        catalog.metadata_store.read_state(&.to_json).should eq(reopened.metadata_store.read_state(&.to_json))
        Catalog.open(store, "lake").metadata_store.read_state(&.to_json).should eq(reopened.metadata_store.read_state(&.to_json))
      end
    end

    it "raises for damaged versions" do
      store = ObjectStore::MemoryObjectStore.new
      catalog = Catalog.open(store, "lake")
      7.times { |i| catalog.create_schema("s#{i}") }
      path = store.list("lake").select(&.matches?(/ducklake_metadata\.v/)).max
      good = String.new(store.get(path))
      [good.sub(/"base":\d+/, %("base":7)), good.sub(/"base":\d+/, %("base":0)), good.sub(/"base":\d+/, %("base":-1)), good[0, good.size // 2], "[]", good.sub(/"next_file_id":\d+/, %("next_file_id":#{Int64::MAX})), good.sub(/"schemas":\[/, %("schemas":{)), good.sub(/"removed":\{/, %("removed":[)), good.sub(",\"added\":", ",\"more\":")].each do |bad|
        store.put(path, bad.to_slice)
        expect_raises(DuckLakeError) { Catalog.open(store, "lake") }
      end
    end
  end

  describe "JSON catalogs" do
    it "read timestamps in seconds, which Parquet cannot hold" do
      store = ObjectStore::MemoryObjectStore.new
      catalog = Catalog.open(store, "lake")
      catalog.create_schema("s")
      columns = schema(id: DT.int64, a: DT.timestamp(TimeUnit::Second), b: DT.timestamp(TimeUnit::Second, "UTC"))
      catalog.create_table("s", "t", columns)
      with_checked_pool do |pool|
        rows = batch(pool, columns, [1_i64, 2_i64], [1_700_000_000_i64, nil], [-5_i64, 0_i64])
        catalog.append_batches("s", "t", [rows], pool: pool)
        rows.release
        table = catalog.table("s", "t")
        table.read_batches(pool: pool).tap { |batches| batches[0].schema.should eq(columns) }.each(&.release)
        rows(table, pool).should eq([[1_i64, 1_700_000_000_i64, -5_i64], [2_i64, nil, 0_i64]])
        rows(table, pool, columns: ["b"]).size.should eq(2)
      end
    end
  end

  describe ".migrate_to_sqlite" do
    it "keeps snapshots, schema changes and deletes" do
      with_directory do |dir|
        with_checked_pool do |pool|
          json = Catalog.open(ObjectStore::LocalObjectStore.new(dir), "lake")
          json.create_schema("Sales")
          columns = schema(id: DT.int64, amount: DT.float64, note: DT.utf8_view, at: DT.timestamp(TimeUnit::Millisecond))
          json.create_table("Sales", "orders", columns)
          table = json.table("Sales", "orders")
          rows = batch(pool, columns, (0_i64...20_i64).to_a, (0...20).map { |i| i == 3 ? Float64::NAN : i / 2 }, (0...20).map { |i| i.odd? ? "n#{i}" : nil }, (0...20).map { |i| 1000_i64 * i })
          2.times { table.append_batches([rows], pool: pool) }
          rows.release
          table.rename_column("amount", "total")
          table.add_column("amount", DT.int32)
          table.add_column("flag", DT.boolean, initial_default: "true")
          json.write_delete_file("Sales", "orders", table.data_files[0].data_file_id, [0_i64, 1_i64, 5_i64], pool: pool)
          json.write_delete_file("Sales", "orders", table.data_files[0].data_file_id, [1_i64, 7_i64], pool: pool)
          json.delete_files("Sales", "orders", [table.data_files[1].data_file_id])
          json.create_table("Sales", "gone", schema(x: DT.date32))
          json.drop_table("Sales", "gone")
          snapshots = (0_i64..json.current_snapshot_id).select { |id| json.table_at_snapshot("Sales", "orders", id) rescue nil }

          lake = Arrow::DuckLake.migrate_to_sqlite(json, "#{dir}/lake.sqlite", pool: pool)
          snapshots.size.should be > 6
          snapshots.each do |id|
            old, new = json.table_at_snapshot("Sales", "orders", id), lake.table_at_snapshot("Sales", "orders", id)
            new.schema.column_names.should eq(old.columns.map(&.column_name))
            rows(new, pool).to_s.should eq(rows(old, pool).to_s)
          end
          lake.table_names("Sales").should eq(["orders"])
          lake.schema_names.sort.should eq(["Sales", "main"])

          # The new catalog can be changed, and the old one still be read.
          before = rows(table, pool).size
          target = lake.table("Sales", "orders")
          target.delete(Pred.eq("id", 9_i64), pool: pool).deleted.should eq(1)
          target.update({"flag" => false}, where: Pred.lt("id", 5_i64), pool: pool).updated.should eq(3)
          target.row_count.should eq(before - 1)
          rows(table, pool).size.should eq(before)
          integrity("#{dir}/lake.sqlite").should eq("ok")
          # Every client finds the files, whatever object store the old catalog used.
          current = rows(target, pool)
          again = Arrow::DuckLake.open_sqlite("#{dir}/lake.sqlite", create: false)
          again.storage.data_path.should eq("#{dir}/lake/")
          rows(again.table("Sales", "orders"), pool).to_s.should eq(current.to_s)
          again.close
          expect_raises(ConflictError) { Arrow::DuckLake.migrate_to_sqlite(json, "#{dir}/lake.sqlite") }
          lake.close
        end
      end
    end

    it "writes nothing if a delete file is missing" do
      with_directory do |dir|
        with_checked_pool do |pool|
          json = Catalog.open(ObjectStore::LocalObjectStore.new(dir), "lake")
          json.create_schema("main")
          json.create_table("main", "t", schema(id: DT.int64))
          rows = batch(pool, schema(id: DT.int64), [1_i64, 2_i64])
          json.append_batches("main", "t", [rows], pool: pool)
          rows.release
          json.write_delete_file("main", "t", json.table("main", "t").data_files[0].data_file_id, [0_i64], pool: pool)
          ::File.delete("#{dir}/#{json.table("main", "t").delete_files[0].path}")
          expect_raises(NotFoundError) { Arrow::DuckLake.migrate_to_sqlite(json, "#{dir}/lake.sqlite", pool: pool) }
          expect_raises(NotFoundError) { Arrow::DuckLake.open_sqlite("#{dir}/lake.sqlite", create: false) }
        end
      end
    end
  end
end
