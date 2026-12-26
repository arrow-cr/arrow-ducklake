require "./spec_helper"
require "file_utils"

describe Arrow::DuckLake do
  describe Arrow::DuckLake::Types do
    it "roundtrips all supported Arrow DataTypes to DuckLake SQL type strings" do
      cases = [
        {Arrow::DataType.boolean, "BOOLEAN"},
        {Arrow::DataType.int8, "TINYINT"},
        {Arrow::DataType.int16, "SMALLINT"},
        {Arrow::DataType.int32, "INTEGER"},
        {Arrow::DataType.int64, "BIGINT"},
        {Arrow::DataType.uint8, "UTINYINT"},
        {Arrow::DataType.uint16, "USMALLINT"},
        {Arrow::DataType.uint32, "UINTEGER"},
        {Arrow::DataType.uint64, "UBIGINT"},
        {Arrow::DataType.float32, "FLOAT"},
        {Arrow::DataType.float64, "DOUBLE"},
        {Arrow::DataType.utf8_view, "VARCHAR"},
        {Arrow::DataType.binary_view, "BLOB"},
        {Arrow::DataType.date32, "DATE"},
        {Arrow::DataType.timestamp(Arrow::TimeUnit::Second, nil), "TIMESTAMP_S"},
        {Arrow::DataType.timestamp(Arrow::TimeUnit::Millisecond, nil), "TIMESTAMP_MS"},
        {Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond, nil), "TIMESTAMP_US"},
        {Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond, nil), "TIMESTAMP_NS"},
        {Arrow::DataType.timestamp(Arrow::TimeUnit::Second, "UTC"), "TIMESTAMPTZ_S"},
        {Arrow::DataType.timestamp(Arrow::TimeUnit::Millisecond, "UTC"), "TIMESTAMPTZ_MS"},
        {Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond, "UTC"), "TIMESTAMPTZ_US"},
        {Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond, "UTC"), "TIMESTAMPTZ_NS"},
      ]

      cases.each do |(dt, sql_name)|
        Arrow::DuckLake::Types.from_arrow_type(dt).should eq(sql_name)
        Arrow::DuckLake::Types.to_arrow_type(sql_name).should eq(dt)
      end

      # Aliases
      Arrow::DuckLake::Types.to_arrow_type("bool").should eq(Arrow::DataType.boolean)
      Arrow::DuckLake::Types.to_arrow_type("int").should eq(Arrow::DataType.int32)
      Arrow::DuckLake::Types.to_arrow_type("long").should eq(Arrow::DataType.int64)
      Arrow::DuckLake::Types.to_arrow_type("string").should eq(Arrow::DataType.utf8_view)
      Arrow::DuckLake::Types.to_arrow_type("bytea").should eq(Arrow::DataType.binary_view)
      Arrow::DuckLake::Types.to_arrow_type("timestamp").should eq(Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond, nil))
      Arrow::DuckLake::Types.to_arrow_type("timestamptz").should eq(Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond, "UTC"))

      expect_raises(Arrow::UnsupportedError) do
        Arrow::DuckLake::Types.to_arrow_type("GEOMETRY")
      end
      expect_raises(Arrow::UnsupportedError) do
        Arrow::DuckLake::Types.from_arrow_type(Arrow::DataType.null)
      end
    end
  end

  describe "MetadataStore & Persistence" do
    it "rolls back MemoryMetadataStore and ObjectStoreMetadataStore atomically on exception" do
      mem = Arrow::DuckLake::MemoryMetadataStore.new
      expect_raises(Exception, "boom") do
        mem.transact do |state|
          state.schemas << Arrow::DuckLake::SchemaRecord.new(1_i64, "u1", 1_i64, "tmp", "tmp/")
          raise "boom"
        end
      end
      mem.read_state(&.schemas.empty?).should be_true

      obj_store = ObjectStore::MemoryObjectStore.new
      meta_store = Arrow::DuckLake::ObjectStoreMetadataStore.new(obj_store, "meta.json")
      expect_raises(Exception, "fail") do
        meta_store.transact do |state|
          state.schemas << Arrow::DuckLake::SchemaRecord.new(1_i64, "u1", 1_i64, "tmp", "tmp/")
          raise "fail"
        end
      end
      meta_store.read_state(&.schemas.empty?).should be_true
      meta_store.reload
      meta_store.read_state(&.schemas.empty?).should be_true
    end

    it "persists and reloads across LocalObjectStore restarts" do
      with_checked_pool do |pool|
        dir = File.tempname("arrow_ducklake_local")
        FileUtils.mkdir_p(dir)
        begin
          local = ObjectStore::LocalObjectStore.new(dir)
          cat = Arrow::DuckLake::Catalog.open(local, "lake")
          cat.create_schema("prod")
          schema = Arrow::Schema.new([
            Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
            Arrow::Field.new("name", Arrow::DataType.utf8_view, nullable: true),
          ])
          cat.create_table("prod", "users", schema)

          batch = Arrow::RecordBatch.new(schema, [
            Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
            Arrow::Utf8ViewArray.from_nullable(["alice", "bob"], pool: pool),
          ] of Arrow::ColumnArray)
          begin
            snap = cat.append_batches("prod", "users", [batch], pool)
            reopened = Arrow::DuckLake::Catalog.open(ObjectStore::LocalObjectStore.new(dir), "lake")
            reopened.current_snapshot_id.should eq(snap)

            out = reopened.table("prod", "users").read_batches(pool: pool)
            begin
              ids = out.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }
              names = out.flat_map { |b| b["name"].as(Arrow::Utf8ViewArray).to_a }
              ids.should eq([1_i64, 2_i64])
              names.should eq(["alice", "bob"])
            ensure
              out.each(&.release)
            end
          ensure
            batch.release
          end
        ensure
          FileUtils.rm_rf(dir)
        end
      end
    end
  end

  describe "Schema & Table CRUD" do
    it "supports create/list/drop schemas and tables with conflict/not-found checks and time-travel" do
      with_checked_pool do |pool|
        store = ObjectStore::MemoryObjectStore.new
        catalog = Arrow::DuckLake::Catalog.new(store, "crud")

        catalog.create_schema("s1")
        catalog.schema_names.should eq(["s1"])
        catalog.schema?("s1").should_not be_nil
        catalog.schema?("missing").should be_nil

        expect_raises(Arrow::DuckLake::AlreadyExistsError) do
          catalog.create_schema("s1")
        end

        schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64, nullable: false)])
        catalog.create_table("s1", "t1", schema)
        catalog.table_names("s1").should eq(["t1"])

        expect_raises(Arrow::DuckLake::AlreadyExistsError) do
          catalog.create_table("s1", "t1", schema)
        end

        # Cannot drop non-empty schema without cascade
        expect_raises(Arrow::DuckLake::ConflictError) do
          catalog.drop_schema("s1")
        end

        b = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([42_i64], pool: pool)] of Arrow::ColumnArray)
        snap_with_data = begin
          catalog.append_batches("s1", "t1", [b], pool)
        ensure
          b.release
        end

        # Drop table hides it from latest, but historical snapshot still reads it
        catalog.drop_table("s1", "t1")
        catalog.table?("s1", "t1").should be_nil
        expect_raises(Arrow::DuckLake::NotFoundError) do
          catalog.table("s1", "t1")
        end

        hist_batches = catalog.table_at_snapshot("s1", "t1", snap_with_data).read_batches(pool: pool)
        begin
          hist_batches.flat_map { |x| x["id"].as(Arrow::Int64Array).to_a.compact }.should eq([42_i64])
        ensure
          hist_batches.each(&.release)
        end

        # Now empty schema can be dropped cleanly; cascade drop also works on populated schema
        catalog.drop_schema("s1")
        catalog.schema_names.should be_empty

        catalog.create_schema("s2")
        catalog.create_table("s2", "t2", schema)
        catalog.drop_schema("s2", cascade: true)
        catalog.schema_names.should be_empty
        catalog.table?("s2", "t2").should be_nil

        expect_raises(Arrow::DuckLake::NotFoundError) do
          catalog.drop_schema("no_such_schema")
        end
      end
    end
  end

  describe "DuckLake Catalog Lifecycle, Evolution, Pruning & Time-Travel" do
    it "supports relational metadata tables, ObjectStore JSON checkpoints, multi-snapshot time-travel, schema evolution (add + rename + drop), stats pruning, delete_files, expire_snapshots, and Arrow metadata reads" do
      with_checked_pool do |pool|
        store = ObjectStore::MemoryObjectStore.new
        catalog = Arrow::DuckLake::Catalog.open(store, "dl_warehouse")

        catalog.create_schema("analytics")
        base_schema = Arrow::Schema.new([
          Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: false),
          Arrow::Field.new("amount", Arrow::DataType.float64, nullable: false),
        ])
        catalog.create_table("analytics", "sales", base_schema)

        b1 = Arrow::RecordBatch.new(base_schema, [
          Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
          Arrow::Utf8ViewArray.from_values(["us", "us"], pool: pool),
          Arrow::Float64Array.from_values([10.0, 25.0], pool: pool),
        ] of Arrow::ColumnArray)

        b2 = Arrow::RecordBatch.new(base_schema, [
          Arrow::Int64Array.from_values([3_i64, 4_i64], pool: pool),
          Arrow::Utf8ViewArray.from_values(["eu", "eu"], pool: pool),
          Arrow::Float64Array.from_values([200.0, 350.0], pool: pool),
        ] of Arrow::ColumnArray)

        evolved_schema = Arrow::Schema.new([
          Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: false),
          Arrow::Field.new("revenue", Arrow::DataType.float64, nullable: false),
          Arrow::Field.new("tier", Arrow::DataType.utf8_view, nullable: true),
        ])

        b3 = Arrow::RecordBatch.new(evolved_schema, [
          Arrow::Int64Array.from_values([5_i64, 6_i64], pool: pool),
          Arrow::Utf8ViewArray.from_values(["ap", "ap"], pool: pool),
          Arrow::Float64Array.from_values([600.0, 800.0], pool: pool),
          Arrow::Utf8ViewArray.from_nullable(["gold", nil], pool: pool),
        ] of Arrow::ColumnArray)

        begin
          snap_b1 = catalog.append_batches("analytics", "sales", [b1], pool)
          snap_b2 = catalog.append_batches("analytics", "sales", [b2], pool)

          # Verify JSON checkpoint persistence by reopening a brand new Catalog instance
          reopened = Arrow::DuckLake::Catalog.open(store, "dl_warehouse")
          reopened.current_snapshot_id.should eq(snap_b2)
          reopened.active_data_files("analytics", "sales").size.should eq(2)

          # Schema evolution: add_column + rename_column (preserving permanent column_id)
          reopened.add_column("analytics", "sales", "tier", Arrow::DataType.utf8_view, nullable: true)
          reopened.rename_column("analytics", "sales", "amount", "revenue")
          snap_b3 = reopened.append_batches("analytics", "sales", [b3], pool)

          # Verify file-level min/max statistics pruning on renamed column `revenue`
          sales_tbl = reopened.table("analytics", "sales")
          plan_high = sales_tbl.scan_plan(predicates: [Arrow::Parquet::RowGroupPredicate.gt("revenue", 500.0)])
          plan_high.active_files.size.should eq(1)
          plan_high.pruned_files.should eq(2)

          plan_low = sales_tbl.scan_plan(predicates: [Arrow::Parquet::RowGroupPredicate.lte("revenue", 50.0)])
          plan_low.active_files.size.should eq(1)
          plan_low.pruned_files.should eq(2)

          # Predicate on newly added column `tier` prunes older files where `tier` is implicitly NULL
          plan_tier = sales_tbl.scan_plan(predicates: [Arrow::Parquet::RowGroupPredicate.eq("tier", "gold")])
          plan_tier.active_files.size.should eq(1)
          plan_tier.pruned_files.should eq(2)

          # Read all rows across evolved schema (old files had `amount` and no `tier`, new file has `revenue` + `tier`)
          all_res = sales_tbl.read_batches(pool: pool)
          begin
            ids = all_res.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }
            revs = all_res.flat_map { |b| b["revenue"].as(Arrow::Float64Array).to_a.compact }
            tiers = all_res.flat_map { |b| b["tier"].as(Arrow::Utf8ViewArray).to_a }
            ids.should eq([1_i64, 2_i64, 3_i64, 4_i64, 5_i64, 6_i64])
            revs.should eq([10.0, 25.0, 200.0, 350.0, 600.0, 800.0])
            tiers.should eq([nil, nil, nil, nil, "gold", nil])
          ensure
            all_res.each(&.release)
          end

          # Project ONLY the newly added `tier` column across all 3 files (synthesizes null batches for older files)
          tier_only = sales_tbl.read_batches(projection: [3], pool: pool)
          begin
            tier_vals = tier_only.flat_map { |b| b["tier"].as(Arrow::Utf8ViewArray).to_a }
            tier_vals.should eq([nil, nil, nil, nil, "gold", nil])
          ensure
            tier_only.each(&.release)
          end

          # Streaming read with limit
          stream = sales_tbl.open_stream(projection: [0, 2], limit: 3_i64, pool: pool)
          streamed_ids = [] of Int64
          streamed_revs = [] of Float64
          stream.with_batches do |cursor|
            cursor.each do |lease|
              streamed_ids.concat(lease["id"].as(Arrow::Int64Array).to_a.compact)
              streamed_revs.concat(lease["revenue"].as(Arrow::Float64Array).to_a.compact)
            end
          end
          streamed_ids.should eq([1_i64, 2_i64, 3_i64])
          streamed_revs.should eq([10.0, 25.0, 200.0])

          # Time-travel to snap_b1 (schema still had `amount`, only 2 rows)
          tt_tbl = reopened.table_at_snapshot("analytics", "sales", snap_b1)
          tt_tbl.schema.fields.map(&.name).should eq(["id", "region", "amount"])
          tt_res = tt_tbl.read_batches(pool: pool)
          begin
            tt_ids = tt_res.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }
            tt_amts = tt_res.flat_map { |b| b["amount"].as(Arrow::Float64Array).to_a.compact }
            tt_ids.should eq([1_i64, 2_i64])
            tt_amts.should eq([10.0, 25.0])
          ensure
            tt_res.each(&.release)
          end

          # Mutating a pinned time-travel table must fail
          expect_raises(Arrow::DuckLake::DuckLakeError) do
            tt_tbl.append_batches([b1], pool)
          end

          # Schema evolution: drop_column hides `region` from latest while keeping snap_b3 intact
          reopened.drop_column("analytics", "sales", "region")
          reopened.table("analytics", "sales").schema.fields.map(&.name).should eq(["id", "revenue", "tier"])
          reopened.table_at_snapshot("analytics", "sales", snap_b3).schema.fields.map(&.name).should eq(["id", "region", "revenue", "tier"])

          dropped_res = reopened.table("analytics", "sales").read_batches(pool: pool)
          begin
            dropped_res.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }.should eq([1_i64, 2_i64, 3_i64, 4_i64, 5_i64, 6_i64])
          ensure
            dropped_res.each(&.release)
          end

          # Inspect all 7 normalized metadata tables as Arrow RecordBatches
          snap_batch = reopened.read_metadata_table("ducklake_snapshot", pool).not_nil!
          begin
            snap_batch.row_count.should eq(reopened.snapshots.size)
          ensure
            snap_batch.release
          end

          stats_batch = reopened.read_metadata_table("ducklake_file_column_stats", pool).not_nil!
          begin
            stats_batch.row_count.should eq(10) # 3 + 3 + 4
            stats_batch["value_count"].as(Arrow::Int64Array).to_a.compact.sum.should eq(20_i64)
          ensure
            stats_batch.release
          end

          # delete_files preserves historical snapshot while hiding from latest, then expire_snapshots purges orphan
          files_before = reopened.active_data_files("analytics", "sales")
          first_file = files_before.first
          snap_del = reopened.delete_files("analytics", "sales", [first_file.data_file_id])
          reopened.active_data_files("analytics", "sales").size.should eq(2)
          reopened.active_data_files("analytics", "sales", snapshot_id: snap_b3).size.should eq(3)

          # Add a delete file and verify metadata table visibility
          reopened.write_delete_file("analytics", "sales", files_before[1].data_file_id, [1_i64], pool)
          del_batch = reopened.read_metadata_table("ducklake_delete_file", pool).not_nil!
          begin
            del_batch["delete_count"].as(Arrow::Int64Array).raw_value(0).should eq(1_i64)
          ensure
            del_batch.release
          end

          store.exists?(first_file.path).should be_true
          expired = reopened.expire_snapshots(snap_del + 1_i64, delete_orphan_files: true)
          expired.should be > 0
          store.exists?(first_file.path).should be_false

          # Still-active older file (b2, originally written with `amount`) remains readable after expire_snapshots!
          remaining = reopened.table("analytics", "sales").read_batches(pool: pool)
          begin
            remaining.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }.should eq([3_i64, 5_i64, 6_i64])
            remaining.flat_map { |b| b["revenue"].as(Arrow::Float64Array).to_a.compact }.should eq([200.0, 600.0, 800.0])
          ensure
            remaining.each(&.release)
          end
        ensure
          b1.release
          b2.release
          b3.release
        end
      end
    end

    it "supports atomic transaction rollback, TableStatistics, AND/OR/IN/string pruning, and all 7 metadata tables" do
      with_checked_pool do |pool|
        store = ObjectStore::MemoryObjectStore.new
        catalog = Arrow::DuckLake::Catalog.new(store, "mem_dl")
        catalog.create_schema("app")

        schema = Arrow::Schema.new([
          Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("tag", Arrow::DataType.utf8_view, nullable: true),
        ])
        catalog.create_table("app", "items", schema)

        # Atomic rollback: duplicate column name leaves snapshot_id unchanged
        snap_before = catalog.current_snapshot_id
        expect_raises(Arrow::SchemaError) do
          catalog.add_column("app", "items", "id", Arrow::DataType.int64)
        end
        catalog.current_snapshot_id.should eq(snap_before)

        b1 = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
          Arrow::Utf8ViewArray.from_nullable(["alpha", "beta"], pool: pool),
        ] of Arrow::ColumnArray)

        b2 = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values([10_i64, 20_i64], pool: pool),
          Arrow::Utf8ViewArray.from_nullable(["omega", nil], pool: pool),
        ] of Arrow::ColumnArray)

        begin
          catalog.append_batches("app", "items", [b1], pool)
          catalog.append_batches("app", "items", [b2], pool)

          tbl = catalog.table("app", "items")
          stats = tbl.statistics
          stats.row_count.should eq(4_i64)
          stats.file_count.should eq(2)
          stats.column("tag").not_nil!.null_count.should eq(1_i64)
          stats.column("id").not_nil!.min_value.should eq("1")
          stats.column("id").not_nil!.max_value.should eq("20")

          # Numeric range pruning (id > 5)
          p1 = tbl.scan_plan(predicates: [Arrow::Parquet::RowGroupPredicate.gt("id", 5_i64)])
          p1.active_files.size.should eq(1)
          p1.pruned_files.should eq(1)

          # String bound pruning (tag = 'alpha')
          p2 = tbl.scan_plan(predicates: [Arrow::Parquet::RowGroupPredicate.eq("tag", "alpha")])
          p2.active_files.size.should eq(1)
          p2.pruned_files.should eq(1)

          # AND pruning (id >= 1 AND tag = 'omega')
          p_and = tbl.scan_plan(predicates: [
            Arrow::Parquet::RowGroupPredicate.and(
              Arrow::Parquet::RowGroupPredicate.gte("id", 1_i64),
              Arrow::Parquet::RowGroupPredicate.eq("tag", "omega"),
            ),
          ])
          p_and.active_files.size.should eq(1)
          p_and.pruned_files.should eq(1)

          # OR pruning (id = 1 OR id = 2) -> prunes b2
          p_or = tbl.scan_plan(predicates: [
            Arrow::Parquet::RowGroupPredicate.or(
              Arrow::Parquet::RowGroupPredicate.eq("id", 1_i64),
              Arrow::Parquet::RowGroupPredicate.eq("id", 2_i64),
            ),
          ])
          p_or.active_files.size.should eq(1)
          p_or.pruned_files.should eq(1)

          # IN-list pruning (id IN [10, 15]) -> prunes b1
          p_in = tbl.scan_plan(predicates: [
            Arrow::Parquet::RowGroupPredicate.in_list("id", [10_i64, 15_i64] of Arrow::Parquet::PredicateValue),
          ])
          p_in.active_files.size.should eq(1)
          p_in.pruned_files.should eq(1)

          # Verify all 7 metadata tables can be queried via MetadataTables
          Arrow::DuckLake::MetadataTables::TABLE_NAMES.each do |mname|
            catalog.metadata_table_schema(mname).size.should be > 0
            if mb = catalog.read_metadata_table(mname, pool)
              mb.row_count.should be > 0
              mb.release
            end
          end

          # Columns added after older files account for their rows via null count or initial default.
          tbl.add_column("n", Arrow::DataType.int64)
          tbl.add_column("v", Arrow::DataType.int64, initial_default: "42")
          evolved_schema = tbl.schema
          b3 = Arrow::RecordBatch.new(evolved_schema, [
            Arrow::Int64Array.from_values([30_i64], pool),
            Arrow::Utf8ViewArray.from_nullable(["delta"], pool),
            Arrow::Int64Array.from_values([7_i64], pool),
            Arrow::Int64Array.from_values([5_i64], pool),
          ] of Arrow::ColumnArray)
          begin
            catalog.append_batches("app", "items", [b3], pool)
          ensure
            b3.release
          end
          evolved = tbl.statistics
          evolved.column("n").not_nil!.null_count.should eq(4_i64)
          evolved.column("n").not_nil!.min_value.should eq("7")
          evolved.column("n").not_nil!.max_value.should eq("7")
          evolved.column("v").not_nil!.null_count.should eq(0_i64)
          evolved.column("v").not_nil!.min_value.should eq("5")
          evolved.column("v").not_nil!.max_value.should eq("42")
        ensure
          b1.release
          b2.release
        end
      end
    end

    it "supports overwrite_batches, positional write_delete_file filtering, and Parquet row-group pushdown across renames" do
      with_checked_pool do |pool|
        store = ObjectStore::MemoryObjectStore.new
        catalog = Arrow::DuckLake::Catalog.new(store, "ops")
        catalog.create_schema("main")

        schema = Arrow::Schema.new([
          Arrow::Field.new("k", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("v", Arrow::DataType.utf8_view, nullable: false),
        ])
        catalog.create_table("main", "kv", schema)

        # Write 2 separate row groups (row_group_size = 2) into one file
        b_rg0 = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
          Arrow::Utf8ViewArray.from_values(["a", "b"], pool: pool),
        ] of Arrow::ColumnArray)

        b_rg1 = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values([100_i64, 200_i64], pool: pool),
          Arrow::Utf8ViewArray.from_values(["c", "d"], pool: pool),
        ] of Arrow::ColumnArray)

        b_over = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values([999_i64], pool: pool),
          Arrow::Utf8ViewArray.from_values(["replaced"], pool: pool),
        ] of Arrow::ColumnArray)

        begin
          opts = Arrow::Parquet::WriterOptions.new(row_group_size: 2)
          snap1 = catalog.append_batches("main", "kv", [b_rg0, b_rg1], pool, opts)
          df_id = catalog.active_data_files("main", "kv").first.data_file_id

          # Rename column `k` -> `key_id` and push a predicate that prunes row group 0 inside Parquet!
          catalog.rename_column("main", "kv", "k", "key_id")
          metrics = Arrow::Parquet::ReadMetrics.new
          pushed = catalog.table("main", "kv").read_batches(
            predicates: [Arrow::Parquet::RowGroupPredicate.gte("key_id", 100_i64)],
            pool: pool,
            metrics: metrics,
          )
          begin
            metrics.row_groups_pruned.should eq(1)
            metrics.row_groups_read.should eq(1)
            pushed.flat_map { |b| b["key_id"].as(Arrow::Int64Array).to_a.compact }.should eq([100_i64, 200_i64])
          ensure
            pushed.each(&.release)
          end

          # Write a real Parquet positional delete file removing row 1 (k=2) and row 2 (k=100)
          snap_del = catalog.write_delete_file("main", "kv", df_id, [1_i64, 2_i64], pool)
          catalog.active_delete_files("main", "kv").size.should eq(1)

          after_del = catalog.table("main", "kv").read_batches(pool: pool)
          begin
            after_del.flat_map { |b| b["key_id"].as(Arrow::Int64Array).to_a.compact }.should eq([1_i64, 200_i64])
            after_del.flat_map { |b| b["v"].as(Arrow::Utf8ViewArray).to_a.compact }.should eq(["a", "d"])
          ensure
            after_del.each(&.release)
          end

          # Deleting row 0 too removes all rows of row group 0 (full row-group skip)
          catalog.write_delete_file("main", "kv", df_id, [0_i64], pool)
          after_full_rg_del = catalog.table("main", "kv").read_batches(pool: pool)
          begin
            after_full_rg_del.flat_map { |b| b["key_id"].as(Arrow::Int64Array).to_a.compact }.should eq([200_i64])
          ensure
            after_full_rg_del.each(&.release)
          end

          # Time-travel before positional delete still sees all 4 rows
          before_del = catalog.table_at_snapshot("main", "kv", snap1).read_batches(pool: pool)
          begin
            before_del.flat_map { |b| b["k"].as(Arrow::Int64Array).to_a.compact }.should eq([1_i64, 2_i64, 100_i64, 200_i64])
          ensure
            before_del.each(&.release)
          end

          # Rename back for overwrite_batches
          catalog.rename_column("main", "kv", "key_id", "k")
          catalog.overwrite_batches("main", "kv", [b_over], pool)
          catalog.active_data_files("main", "kv").size.should eq(1)
          catalog.active_delete_files("main", "kv").should be_empty

          over_res = catalog.table("main", "kv").read_batches(pool: pool)
          begin
            over_res.flat_map { |b| b["k"].as(Arrow::Int64Array).to_a.compact }.should eq([999_i64])
            over_res.flat_map { |b| b["v"].as(Arrow::Utf8ViewArray).to_a.compact }.should eq(["replaced"])
          ensure
            over_res.each(&.release)
          end

          # Historical snapshot `snap_del` still sees the pre-overwrite deleted view
          snap_del_res = catalog.table_at_snapshot("main", "kv", snap_del).read_batches(pool: pool)
          begin
            snap_del_res.flat_map { |b| b["key_id"].as(Arrow::Int64Array).to_a.compact }.should eq([1_i64, 200_i64])
          ensure
            snap_del_res.each(&.release)
          end

          # delete_files by path basename
          over_file = catalog.active_data_files("main", "kv").first
          catalog.delete_files("main", "kv", [File.basename(over_file.path)])
          catalog.active_data_files("main", "kv").should be_empty

          # Overwrite with empty batches clears active files
          catalog.append_batches("main", "kv", [b_over], pool)
          catalog.overwrite_batches("main", "kv", [] of Arrow::RecordBatch, pool)
          catalog.active_data_files("main", "kv").should be_empty
          catalog.table("main", "kv").read_batches(pool: pool).should be_empty
        ensure
          b_rg0.release
          b_rg1.release
          b_over.release
        end
      end
    end

    it "collects stats accurately over SelectionVector-filtered batches and handles concurrent fiber appends/reads" do
      with_checked_pool do |pool|
        store = ObjectStore::MemoryObjectStore.new
        catalog = Arrow::DuckLake::Catalog.new(store, "conc")
        catalog.create_schema("mt")

        schema = Arrow::Schema.new([
          Arrow::Field.new("id", Arrow::DataType.uint32, nullable: false),
          Arrow::Field.new("flag", Arrow::DataType.boolean, nullable: true),
          Arrow::Field.new("score", Arrow::DataType.float64, nullable: true),
        ])
        catalog.create_table("mt", "events", schema)

        # StatsCollector with SelectionVector + NaN + Bool + UInt32
        cols = catalog.table("mt", "events").columns
        raw_batch = Arrow::RecordBatch.new(schema, [
          Arrow::UInt32Array.from_values([10_u32, 20_u32, 30_u32], pool: pool),
          Arrow::BooleanArray.from_nullable([false, true, nil], pool: pool),
          Arrow::Float64Array.from_nullable([Float64::NAN, 1.5, 9.5], pool: pool),
        ] of Arrow::ColumnArray)
        sel = Arrow::SelectionVector.from_indices([1_u32, 2_u32], pool: pool)
        filtered = Arrow::RecordBatch.new(schema, raw_batch.columns.map(&.retain), 3, sel)
        begin
          nrows, stats = Arrow::DuckLake::StatsCollector.collect(1_i64, 1_i64, cols, [filtered])
          nrows.should eq(2_i64)
          stats[0].min_value.should eq("20")
          stats[0].max_value.should eq("30")
          stats[1].min_value.should eq("true")
          stats[1].max_value.should eq("true")
          stats[1].null_count.should eq(1_i64)
          stats[2].min_value.should eq("1.5")
          stats[2].max_value.should eq("9.5")

          # Negative signed predicate against unsigned column prunes correctly
          df = Arrow::DuckLake::DataFileRecord.new(1_i64, 1_i64, 1_i64, 0_i64, "f.parquet", 2_i64, 64_i64)
          cols_by_name = cols.to_h { |c| {c.column_name, c} }
          stats_by_id = stats.to_h { |s| {s.column_id, s} }
          Arrow::DuckLake::FilePruner.can_prune?(df, cols_by_name, stats_by_id, [
            Arrow::Parquet::RowGroupPredicate.lt("id", -1_i64),
          ]).should be_true
          Arrow::DuckLake::FilePruner.can_prune?(df, cols_by_name, stats_by_id, [
            Arrow::Parquet::RowGroupPredicate.gt("id", -1_i64),
          ]).should be_false
        ensure
          filtered.release
          raw_batch.release
        end

        # Concurrent fiber appends and reads under Sync::RWLock
        done = Channel(Exception?).new(8)
        4.times do |w|
          spawn do
            begin
              b = Arrow::RecordBatch.new(schema, [
                Arrow::UInt32Array.from_values([(w * 10 + 1).to_u32, (w * 10 + 2).to_u32], pool: pool),
                Arrow::BooleanArray.from_nullable([true, false], pool: pool),
                Arrow::Float64Array.from_nullable([w.to_f64, w.to_f64 + 0.5], pool: pool),
              ] of Arrow::ColumnArray)
              begin
                catalog.append_batches("mt", "events", [b], pool)
              ensure
                b.release
              end
              done.send(nil)
            rescue ex
              done.send(ex)
            end
          end
        end

        4.times do
          spawn do
            begin
              res = catalog.table("mt", "events").read_batches(pool: pool)
              res.each(&.release)
              done.send(nil)
            rescue ex
              done.send(ex)
            end
          end
        end

        8.times do
          if ex = done.receive
            raise ex
          end
        end

        final = catalog.table("mt", "events").read_batches(pool: pool)
        begin
          final.sum(&.row_count).should eq(8)
        ensure
          final.each(&.release)
        end
      end
    end
  end

  describe "Arrow::Dataset::WritableTable & Arrow::Dataset::ScanPlan conformance" do
    it "operates through generic Arrow::Dataset::Table / WritableTable / ScanPlan interfaces with zero memory leaks" do
      with_checked_pool do |pool|
        store = ObjectStore::MemoryObjectStore.new
        catalog = Arrow::DuckLake::Catalog.new(store, "dataset_iface")
        catalog.create_schema("ds")

        schema = Arrow::Schema.new([
          Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("label", Arrow::DataType.utf8_view, nullable: true),
        ])
        catalog.create_table("ds", "records", schema)

        writable : Arrow::Dataset::WritableTable = catalog.table("ds", "records")
        table : Arrow::Dataset::Table = writable
        table.schema.should eq(schema)

        b1 = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool),
          Arrow::Utf8ViewArray.from_nullable(["a", "b", nil], pool: pool),
        ] of Arrow::ColumnArray)

        b2 = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values([10_i64, 20_i64, 30_i64], pool: pool),
          Arrow::Utf8ViewArray.from_nullable(["x", "y", "z"], pool: pool),
        ] of Arrow::ColumnArray)

        begin
          snap1 = writable.append([b1], pool: pool)
          snap2 = writable.append([b2], pool: pool)
          snap2.should be > snap1

          # Generic ScanPlan inspection, pruning, and describe
          plan : Arrow::Dataset::ScanPlan = table.plan_scan(
            projection: [0],
            predicates: [Arrow::Predicate.gte("id", 10_i64)],
          )
          plan.full_schema.should eq(schema)
          plan.schema.fields.map(&.name).should eq(["id"])
          plan.file_count.should eq(1)
          plan.pruned_files.should eq(1)
          plan.describe.should contain("DuckLakeScan(ds.records@#{snap2})")
          plan.describe.should contain("files=1")
          plan.describe.should contain("pruned_files=1")

          # Generic ScanPlan#read_batches (parallel and sequential)
          [true, false].each do |par|
            batches = plan.read_batches(pool: pool, parallel: par)
            begin
              ids = batches.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }
              ids.should eq([10_i64, 20_i64, 30_i64])
            ensure
              batches.each(&.release)
            end
          end

          # Generic Table#scan with deterministic file_order across multiple files & limit
          all_batches = table.read_batches(pool: pool, parallel: true)
          begin
            ids = all_batches.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }
            ids.should eq([1_i64, 2_i64, 3_i64, 10_i64, 20_i64, 30_i64])
          ensure
            all_batches.each(&.release)
          end

          # Generic Table#scan with cancellation token
          cancel = Arrow::CancellationToken.new
          cancel.cancel
          expect_raises(Arrow::CancelledError) { table.scan(pool: pool, cancellation: cancel).collect_batches }

          # IS NULL / IS NOT NULL file pruning via Arrow::Stats::Pruner
          plan_is_null : Arrow::Dataset::ScanPlan = table.plan_scan(predicates: [Arrow::Predicate.is_null("label")])
          plan_is_null.file_count.should eq(1)
          plan_is_null.pruned_files.should eq(1)

          # Positional delete materialized semantics (no SelectionVector attached)
          first_file = catalog.active_data_files("ds", "records").first
          catalog.write_delete_file("ds", "records", first_file.data_file_id, [1_i64], pool)

          del_batches = table.read_batches(pool: pool, parallel: true)
          begin
            del_batches.each { |b| b.selection.should be_nil }
            ids = del_batches.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }
            ids.should eq([1_i64, 3_i64, 10_i64, 20_i64, 30_i64])
          ensure
            del_batches.each(&.release)
          end

          # DuckLake-specific snapshot_id override on Table#read_batches
          snap1_batches = catalog.table("ds", "records").read_batches(snapshot_id: snap1, pool: pool)
          begin
            ids = snap1_batches.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }
            ids.should eq([1_i64, 2_i64, 3_i64])
          ensure
            snap1_batches.each(&.release)
          end

          # Early stream close across multiple files leaks zero bytes (sequential & parallel)
          writable.append([b1], pool: pool)
          writable.append([b2], pool: pool)
          [true, false].each do |par|
            stream = table.scan(pool: pool, parallel: par)
            begin
              first_batch = stream.next_batch.not_nil!
              first_batch.row_count.should be > 0
              first_batch.release
            ensure
              stream.close
            end
          end

          # Backwards-compatible aliases resolve to shared Arrow::Predicate / Arrow::Dataset types
          Arrow::DuckLake::FilePredicate.should eq(Arrow::Predicate)
          Arrow::DuckLake::CachedParquetMeta.should eq(Arrow::Dataset::CachedParquetMeta)
          Arrow::DuckLake::ParquetMetaCache.should eq(Arrow::Dataset::ParquetMetaCache)
          Arrow::DuckLake::ScanScratch.should eq(Arrow::Dataset::ScanScratch)
          Arrow::DuckLake::ParquetScratchPool.should eq(Arrow::Dataset::ParquetScratchPool)
          Arrow::DuckLake::FastParquetIO.should eq(Arrow::Dataset::FastParquetIO)
          {% if flag?(:execution_context) %}
            Arrow::DuckLake::ParallelScanContext.should eq(Arrow::Dataset::ParallelScanContext)
          {% end %}
        ensure
          b1.release
          b2.release
        end
      end
    end

    it "conforms to Arrow::Dataset::VersionedTable, Table#overwrite, WritableTable#append_stream, and pinned write guards" do
      with_checked_pool do |pool|
        store = ObjectStore::MemoryObjectStore.new
        writer_cat = Arrow::DuckLake::Catalog.open(store, "versioned_lake")
        writer_cat.create_schema("main")

        schema = Arrow::Schema.new([
          Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("label", Arrow::DataType.utf8_view, nullable: true),
        ])
        writer_cat.create_table("main", "events", schema)
        tbl = writer_cat.table("main", "events")

        # Open a second catalog instance to test refresh() across external commits
        reader_cat = Arrow::DuckLake::Catalog.open(store, "versioned_lake")
        reader_tbl = reader_cat.table("main", "events")

        b1 = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
          Arrow::Utf8ViewArray.from_nullable(["one", "two"], pool: pool),
        ] of Arrow::ColumnArray)
        b2 = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values([3_i64, 4_i64], pool: pool),
          Arrow::Utf8ViewArray.from_nullable(["three", "four"], pool: pool),
        ] of Arrow::ColumnArray)
        b3 = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values([100_i64], pool: pool),
          Arrow::Utf8ViewArray.from_nullable(["overwritten"], pool: pool),
        ] of Arrow::ColumnArray)

        begin
          sleep 2.milliseconds
          snap1 = tbl.append([b1], pool: pool)
          sleep 2.milliseconds
          snap2 = tbl.append([b2], pool: pool)
          sleep 2.milliseconds
          snap3 = tbl.overwrite([b3], pool: pool)

          # Verify VersionedTable trait dispatch
          vt : Arrow::Dataset::VersionedTable = tbl
          vt.pinned?.should be_false
          vt.pinned_snapshot_id.should be_nil
          vt.current_snapshot_id.should eq(snap3)

          history = vt.snapshot_history
          history.size.should eq(4) # create, append, append, overwrite
          history.map(&.operation).should eq(["create", "append", "append", "overwrite"])
          history[0].parent_id.should be_nil
          history[1].parent_id.should eq(history[0].id)
          history[2].parent_id.should eq(history[1].id)
          history[3].parent_id.should eq(history[2].id)
          history[3].id.should eq(snap3)

          # at_snapshot time-travel
          pinned1 = vt.at_snapshot(snap1)
          pinned1.pinned?.should be_true
          pinned1.pinned_snapshot_id.should eq(snap1)
          pinned1.current_snapshot_id.should eq(snap1)
          res1 = pinned1.read_batches(pool: pool)
          begin
            res1.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }.should eq([1_i64, 2_i64])
          ensure
            res1.each(&.release)
          end

          # as_of(timestamp_ms) time-travel
          ts_after_snap1 = history[1].timestamp_ms.not_nil!
          as_of1 = vt.as_of(ts_after_snap1)
          as_of1.pinned?.should be_true
          as_of1.pinned_snapshot_id.should eq(snap1)

          ts_after_snap2 = history[2].timestamp_ms.not_nil!
          as_of2 = vt.as_of(ts_after_snap2)
          as_of2.pinned_snapshot_id.should eq(snap2)
          res2 = as_of2.read_batches(pool: pool)
          begin
            res2.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }.should eq([1_i64, 2_i64, 3_i64, 4_i64])
          ensure
            res2.each(&.release)
          end

          expect_raises(Arrow::Dataset::NotFoundError) do
            vt.as_of(0_i64)
          end

          # Latest view sees overwritten rows
          latest_res = tbl.read_batches(pool: pool)
          begin
            latest_res.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }.should eq([100_i64])
            latest_res.flat_map { |b| b["label"].as(Arrow::Utf8ViewArray).to_a }.should eq(["overwritten"])
          ensure
            latest_res.each(&.release)
          end

          # refresh() reloads commits written by another catalog instance
          reader_tbl.current_snapshot_id.should eq(history[0].id)
          reader_tbl.refresh
          reader_tbl.current_snapshot_id.should eq(snap3)
          refreshed_res = reader_tbl.read_batches(pool: pool)
          begin
            refreshed_res.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }.should eq([100_i64])
          ensure
            refreshed_res.each(&.release)
          end

          # WritableTable#append_stream roundtrip
          writer_cat.create_table("main", "events_copy", schema)
          dest : Arrow::Dataset::WritableTable = writer_cat.table("main", "events_copy")
          dest.append_stream(as_of2.scan(pool: pool), pool: pool)
          copy_res = dest.read_batches(pool: pool)
          begin
            copy_res.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }.should eq([1_i64, 2_i64, 3_i64, 4_i64])
          ensure
            copy_res.each(&.release)
          end

          # Pinned-handle write guards reject every mutation cleanly
          pinned_tbl = tbl.at_snapshot(snap1)
          expect_raises(Arrow::DuckLake::DuckLakeError, /pinned/i) { pinned_tbl.append([b1], pool: pool) }
          expect_raises(Arrow::DuckLake::DuckLakeError, /pinned/i) { pinned_tbl.overwrite([b1], pool: pool) }
          expect_raises(Arrow::DuckLake::DuckLakeError, /pinned/i) { pinned_tbl.append_stream(Arrow::EmptyBatchStream.new(schema), pool: pool) }
          expect_raises(Arrow::DuckLake::DuckLakeError, /pinned/i) { pinned_tbl.add_column("extra", Arrow::DataType.int64) }
          expect_raises(Arrow::DuckLake::DuckLakeError, /pinned/i) { pinned_tbl.rename_column("label", "tag") }
          expect_raises(Arrow::DuckLake::DuckLakeError, /pinned/i) { pinned_tbl.drop_column("label") }
        ensure
          b1.release
          b2.release
          b3.release
        end
      end
    end

    it "conforms to Arrow::Dataset::Catalog and shared Arrow::Dataset error markers" do
      with_checked_pool do |pool|
        store = ObjectStore::MemoryObjectStore.new
        dl_cat = Arrow::DuckLake::Catalog.new(store, "cat_trait")
        dl_cat.create_schema("analytics")
        dl_cat.create_schema("staging")

        schema = Arrow::Schema.new([
          Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("name", Arrow::DataType.utf8_view, nullable: true),
        ])
        dl_cat.create_table("analytics", "users", schema)
        dl_cat.create_table("analytics", "orders", schema)

        cat : Arrow::Dataset::Catalog = dl_cat
        cat.list_namespaces.should eq([["analytics"], ["staging"]])
        cat.list_tables(["analytics"]).should eq(["users", "orders"])
        cat.list_tables(["staging"]).should be_empty
        cat.list_tables([] of String).should be_empty

        cat.table_exists?(["analytics"], "users").should be_true
        cat.table_exists?(["analytics"], "missing").should be_false
        cat.table_exists?([] of String, "users").should be_false

        opened = cat.open_table(["analytics"], "users")
        opened.schema.should eq(schema)

        cat.drop_table(["analytics"], "orders")
        cat.table_exists?(["analytics"], "orders").should be_false
        cat.list_tables(["analytics"]).should eq(["users"])

        # Shared error marker modules allow uniform rescue across lakehouse formats
        expect_raises(Arrow::Dataset::NotFoundError) { cat.open_table(["analytics"], "orders") }
        expect_raises(Arrow::Dataset::NotFoundError) { cat.open_table([] of String, "users") }
        expect_raises(Arrow::Dataset::AlreadyExistsError) { dl_cat.create_schema("analytics") }
        expect_raises(Arrow::Dataset::ConflictError) { dl_cat.drop_schema("analytics") }
      end
    end

    it "wires columns: projection, metrics:, bloom_cache:, and Date32/Timestamp predicate normalization" do
      with_checked_pool do |pool|
        store = ObjectStore::MemoryObjectStore.new
        catalog = Arrow::DuckLake::Catalog.new(store, "metrics_bloom")
        catalog.create_schema("main")

        schema = Arrow::Schema.new([
          Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("code", Arrow::DataType.utf8_view, nullable: false),
          Arrow::Field.new("day", Arrow::DataType.date32, nullable: false),
        ])
        catalog.create_table("main", "events", schema)

        # 2024-01-01 = 19723 days since epoch; 2024-06-01 = 19875
        b1 = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
          Arrow::Utf8ViewArray.from_values(["alpha", "beta"], pool: pool),
          Arrow::Int32Array.from_values([19723, 19724], pool: pool, data_type: Arrow::DataType.date32),
        ] of Arrow::ColumnArray)

        b2 = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values([10_i64, 20_i64], pool: pool),
          Arrow::Utf8ViewArray.from_values(["gamma", "delta"], pool: pool),
          Arrow::Int32Array.from_values([19875, 19876], pool: pool, data_type: Arrow::DataType.date32),
        ] of Arrow::ColumnArray)

        begin
          opts = Arrow::Parquet::WriterOptions.new(bloom_filter_columns: ["code"])
          catalog.append_batches("main", "events", [b1], pool, opts)
          catalog.append_batches("main", "events", [b2], pool, opts)

          tbl : Arrow::Dataset::Table = catalog.table("main", "events")

          # Named columns: projection (reordered)
          named = tbl.read_batches(columns: ["code", "id"], pool: pool)
          begin
            named.first.schema.column_names.should eq(["code", "id"])
            named.flat_map { |b| b["code"].as(Arrow::Utf8ViewArray).to_a.compact }.should eq(["alpha", "beta", "gamma", "delta"])
          ensure
            named.each(&.release)
          end

          expect_raises(ArgumentError) { tbl.plan_scan(projection: [0], columns: ["id"]) }
          expect_raises(Arrow::SchemaError) { tbl.plan_scan(columns: ["no_such_col"]) }

          # ISO-8601 Date32 string literal predicate normalized via Arrow::Predicate.normalize_for_schema
          date_metrics = Arrow::Stats::ReadMetrics.new
          date_plan = tbl.plan_scan(
            predicates: [Arrow::Predicate.gte("day", "2024-06-01")],
            metrics: date_metrics,
          )
          date_plan.file_count.should eq(1)
          date_plan.pruned_files.should eq(1)
          date_metrics.files_total.should eq(2_i64)
          date_metrics.files_pruned.should eq(1_i64)

          date_res = date_plan.read_batches(pool: pool)
          begin
            date_res.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }.should eq([10_i64, 20_i64])
            date_metrics.files_read.should eq(1_i64)
            date_metrics.rows_read.should eq(2_i64)
          ensure
            date_res.each(&.release)
          end

          # Bloom filter pruning + BloomFilterCache wiring (value within min..max ["alpha".."delta"] but absent)
          bloom_cache = Arrow::Stats::BloomFilterCache.new
          bloom_metrics = Arrow::Stats::ReadMetrics.new
          # "avocado" falls between "alpha" and "beta" so min/max stats can't prune b1,
          # while Bloom filter on "code" prunes b1's row group!
          bloom_res = tbl.read_batches(
            predicates: [Arrow::Predicate.eq("code", "avocado")],
            pool: pool,
            metrics: bloom_metrics,
            bloom_cache: bloom_cache,
          )
          begin
            bloom_res.should be_empty
            bloom_metrics.files_total.should eq(2_i64)
            bloom_metrics.files_pruned.should eq(1_i64)
            bloom_metrics.row_groups_pruned.should eq(1_i64)
            bloom_metrics.bloom_pruned.should eq(1_i64)
            bloom_cache.size.should eq(1)
          ensure
            bloom_res.each(&.release)
          end
        ensure
          b1.release
          b2.release
        end
      end
    end

    it "reports a delete file that vanishes between planning and reading" do
      with_directory do |dir|
        with_checked_pool do |pool|
          store = ObjectStore::LocalObjectStore.new(dir)
          cat = Arrow::DuckLake::Catalog.open(store, "lake")
          cat.create_schema("s")
          schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64)])
          cat.create_table("s", "t", schema)
          table = cat.table("s", "t")
          batch = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool)] of Arrow::ColumnArray)
          begin
            table.append([batch], pool: pool)
          ensure
            batch.release
          end
          cat.write_delete_file("s", "t", table.data_files[0].data_file_id, [0_i64], pool: pool)
          [false, true].each do |renamed|
            table.rename_column("id", "x") && table.add_column("id", Arrow::DataType.int64, initial_default: "1") if renamed
            plan = table.plan_scan
            plan.describe
            path = "#{dir}/#{table.delete_files[0].path}"
            ::File.rename(path, "#{path}.away")
            expect_raises(Arrow::DuckLake::NotFoundError, "missing") { plan.read_batches(pool: pool).each(&.release) }
            ::File.rename("#{path}.away", path)
            plan.read_batches(pool: pool).sum { |found| found.row_count.tap { found.release } }.should eq(1)
          end
        end
      end
    end

    it "deletes what killed writers left behind, and nothing else" do
      with_directory do |dir|
        with_checked_pool do |pool|
          store = ObjectStore::LocalObjectStore.new(dir)
          schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64)])
          # a lake, and another one inside of it
          cat, inner = {"lake", "lake/inner"}.map do |prefix|
            Arrow::DuckLake::Catalog.open(store, prefix).tap do |c|
              c.create_schema("s")
              c.create_table("s", "t", schema)
              batch = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool)] of Arrow::ColumnArray)
              c.table("s", "t").append([batch], pool: pool)
              batch.release
              c.write_delete_file("s", "t", c.table("s", "t").data_files[0].data_file_id, [0_i64], pool: pool)
            end
          end
          folder = "#{dir}/lake/s/t"
          leftovers = [
            "#{folder}/ducklake-7-#{UUID.random}.parquet", "#{folder}/ducklake-delete-7-#{UUID.random}.parquet",
            "#{folder}/ducklake-8-#{UUID.random}.parquet.tmp.1a2b", "#{dir}/lake/ducklake_metadata.v00000000000000000009.json.tmp.ff",
            "#{dir}/lake/ducklake_metadata.json.tmp.0",
          ]
          others = [
            "#{folder}/ducklake-#{UUID.v7}.parquet", "#{folder}/mine.parquet", "#{folder}/notes.txt.tmp.1", "#{dir}/ducklake_metadata.json.tmp.1",
            "#{dir}/lake/inner/s/t/ducklake-7-#{UUID.random}.parquet", "#{dir}/lake/inner/ducklake_metadata.json.tmp.1",
          ]
          (leftovers + others).each { |path| ::File.write(path, "x") }
          before = Dir.glob("#{dir}/**/*").to_set
          cat.delete_orphaned_files.should be_empty
          relative = leftovers.map(&.lchop("#{dir}/")).sort!
          cat.delete_orphaned_files(older_than: Time.utc + 1.minute, dry_run: true).sort!.should eq(relative)
          Dir.glob("#{dir}/**/*").to_set.should eq(before)
          cat.delete_orphaned_files(older_than: Time.utc + 1.minute).sort!.should eq(relative)
          (before - Dir.glob("#{dir}/**/*").to_set).should eq(leftovers.to_set)
          {cat, inner}.each do |c|
            Arrow::DuckLake::Catalog.open(store, c.data_prefix).table("s", "t").read_batches(pool: pool).sum { |found| found.row_count.tap { found.release } }.should eq(1)
          end
          memory = Arrow::DuckLake::Catalog.open(ObjectStore::MemoryObjectStore.new, "lake")
          memory.data_store.put("lake/s/t/ducklake-1-#{UUID.random}.parquet", Bytes.new(1))
          memory.delete_orphaned_files(older_than: Time.utc + 1.minute).size.should eq(1)
        end
      end
    end

    it "keeps a delete file that another data file still has when it removes snapshots" do
      with_checked_pool do |pool|
        store = ObjectStore::MemoryObjectStore.new
        cat = Arrow::DuckLake::Catalog.open(store, "lake")
        cat.create_schema("s")
        schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64)])
        cat.create_table("s", "t", schema)
        2.times do
          batch = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool)] of Arrow::ColumnArray)
          cat.table("s", "t").append([batch], pool: pool)
          batch.release
        end
        a, b = cat.active_data_files("s", "t")
        shared = "lake/s/t/deletes.parquet"
        bytes, count = Arrow::Dataset::PositionalDeletes.write_single_file_deletes(store, shared, b.path, [0_i64], pool: pool, options: Arrow::Parquet::WriterOptions.new)
        {a, b}.each { |file| cat.add_delete_file("s", "t", file.data_file_id, shared, count, bytes) }
        cat.delete_files("s", "t", [a.data_file_id])
        cat.expire_snapshots(cat.current_snapshot_id, delete_orphan_files: true)
        store.exists?(a.path).should be_false
        store.exists?(shared).should be_true
        cat.table("s", "t").read_batches(pool: pool).sum { |found| found.row_count.tap { found.release } }.should eq(1)
      end
    end

    it "roundtrips MetadataState JSON via FastJson including escaped strings and nulls" do
      store = ObjectStore::MemoryObjectStore.new
      cat = Arrow::DuckLake::Catalog.open(store, "json_fast")
      cat.create_schema("s_\"quoted\"")
      schema = Arrow::Schema.new([
        Arrow::Field.new("note", Arrow::DataType.utf8_view, nullable: true),
      ])
      cat.create_table("s_\"quoted\"", "t1", schema)
      cat.add_column("s_\"quoted\"", "t1", "desc", Arrow::DataType.utf8_view, initial_default: "line1\nline2\\ok")

      reopened = Arrow::DuckLake::Catalog.open(store, "json_fast")
      reopened.schema_names.should eq(["s_\"quoted\""])
      cols = reopened.table("s_\"quoted\"", "t1").columns
      cols.map(&.column_name).should eq(["note", "desc"])
      cols[1].initial_default.should eq("line1\nline2\\ok")
    end
  end
end
