require "./sql_helper"

module Arrow::DuckLake
  ALL_TYPES = {
    b:   DT.boolean,
    i8:  DT.int8,
    i16: DT.int16,
    i32: DT.int32,
    i64: DT.int64,
    u8:  DT.uint8,
    u16: DT.uint16,
    u32: DT.uint32,
    u64: DT.uint64,
    f32: DT.float32,
    f64: DT.float64,
    s:   DT.utf8_view,
    x:   DT.binary_view,
    d:   DT.date32,
    dec: DT.decimal128(20, 3),
    ts:  DT.timestamp(TimeUnit::Microsecond),
    tms: DT.timestamp(TimeUnit::Millisecond),
    tns: DT.timestamp(TimeUnit::Nanosecond),
    tz:  DT.timestamp(TimeUnit::Microsecond, "UTC"),
  }

  describe SQL::Table do
    {0, 100}.each do |inline|
      it "returns values of all types, with inlining limit #{inline}" do
        with_lake(inline: inline) do |lake, pool, _|
          columns = Arrow::Schema.new([Arrow::Field.new("id", DT.int64)] + ALL_TYPES.map { |name, type| Arrow::Field.new(name.to_s, type) }.to_a)
          table = lake.create_table("main", "t", columns)
          values = [
            [1_i64, true, Int8::MIN, Int16::MAX, Int32::MIN, Int64::MAX, UInt8::MAX, UInt16::MAX, UInt32::MAX, UInt64::MAX, -0.5_f32, 1.0e300, "a'b\"é", Bytes[0, 255], -719_162, -12345678901234567890_i128, -1_i64, 1_i64, 1_i64, 0_i64],
            [2_i64] + Array(Scalar).new(ALL_TYPES.size, nil),
            [3_i64, false, 0_i8, 0_i16, 0_i32, 0_i64, 0_u8, 0_u16, 0_u32, 0_u64, Float32::INFINITY, -Float64::INFINITY, "", Bytes.empty, 0, 0_i128, 253_402_300_799_999_999, -1_i64, -1_i64, -62_135_596_800_000_000],
          ].map(&.map(&.as(Scalar)))
          all = Arrow::RecordBatch.new(columns, values.transpose.map_with_index { |column, i| SQL::ScalarBuilder.build(columns[i].data_type, column, pool).as(Arrow::ColumnArray) })
          table.append([all], pool: pool)
          all.release
          rows(table, pool).should eq(values)
          table.data_files.empty?.should eq(inline > 0)
          lake.flush_inlined_data(pool: pool)
          table.data_files.size.should eq(1)
          rows(table, pool).should eq(values)
          columns.fields.each do |field|
            matching(table, pool, Pred.is_null(field.name)).size.should eq(field.name == "id" ? 0 : 1)
          end
        end
      end

      it "deletes, updates and time travels, with inlining limit #{inline}" do
        with_lake(inline: inline) do |lake, pool, _|
          table = lake.create_table("main", "t", schema(id: DT.int64, v: DT.int32, s: DT.utf8_view))
          append(table, pool, (0_i64...50_i64).to_a, (0...50).to_a, (0...50).map(&.to_s))
          first = lake.current_snapshot_id
          expected = (0_i64...50_i64).map { |i| [i, i.to_i32, i.to_s].map(&.as(Scalar)) }

          result = table.delete(Pred.lt("id", 5_i64), pool: pool)
          {result.deleted, result.inserted, result.updated}.should eq({5, 0, 0})
          table.delete(Pred.in_list("s", ["7", "9"]), pool: pool).deleted.should eq(2)
          table.update({"v" => -1, "s" => nil}, where: Pred.eq("id", 10_i64), pool: pool).updated.should eq(1)
          doubled = table.update(where: Pred.gte("id", 48_i64), pool: pool) do |batch|
            ids = (0...batch.row_count).map { |i| SQL::Scalars.get(batch.columns[1], i).as(Int32) * 2 }
            Arrow::RecordBatch.new(schema(v: DT.int32), [Arrow::Int32Array.from_values(ids, pool: pool)] of Arrow::ColumnArray)
          end
          doubled.updated.should eq(2)
          now = expected.reject { |row| row[0].as(Int64) < 5 || row[0].in?(7_i64, 9_i64) }.map do |row|
            case id = row[0].as(Int64)
            when 10_i64   then [id, -1, nil].map(&.as(Scalar))
            when 48_i64.. then [id, id.to_i32 * 2, id.to_s].map(&.as(Scalar))
            else               row
            end
          end
          rows(table, pool).should eq(now)
          table.row_count.should eq(now.size)
          rows(table.at_snapshot(first), pool).should eq(expected)
          table.delete(Pred.eq("id", 3_i64), pool: pool).deleted.should eq(0)
          before = lake.current_snapshot_id
          table.delete(pool: pool).deleted.should eq(now.size)
          rows(table, pool).should be_empty
          rows(table.at_snapshot(before), pool).should eq(now)
          matching(table.at_snapshot(before), pool, Pred.gt("v", 40)).size.should eq(9)
        end
      end

      it "upserts, merges and overwrites, with inlining limit #{inline}" do
        with_lake(inline: inline) do |lake, pool, _|
          # A column without nulls must not get in the way of rows that match nothing.
          columns = Arrow::Schema.new([Arrow::Field.new("id", DT.int64, nullable: false), Arrow::Field.new("v", DT.int32, nullable: false)])
          table = lake.create_table("main", "t", columns)
          append(table, pool, [1_i64, 2_i64, 3_i64], [1, 2, 3])
          source = batch(pool, columns, [2_i64, 4_i64], [20, 40])
          result = table.upsert([source], on: ["id"], pool: pool)
          {result.updated, result.inserted}.should eq({1, 1})
          rows(table, pool).should eq([[1_i64, 1], [2_i64, 20], [3_i64, 3], [4_i64, 40]])
          source.release

          source = batch(pool, columns, [1_i64, 2_i64, 3_i64, 9_i64, 10_i64], [0, 5, 6, 9, 0])
          result = table.merge([source], on: ["id"], pool: pool) do |merge|
            merge.when_matched_delete(where: Pred.eq("source.v", 0))
            merge.when_matched_ignore(where: Pred.eq("v", 20))
            merge.when_matched_update
            merge.when_not_matched_insert(where: Pred.gt("source.v", 0))
            merge.when_not_matched_by_source_update({"v" => -4})
          end
          {result.deleted, result.updated, result.inserted}.should eq({1, 2, 1})
          rows(table, pool).should eq([[2_i64, 20], [3_i64, 6], [4_i64, -4], [9_i64, 9]])

          before = lake.current_snapshot_id
          table.overwrite([source], pool: pool)
          rows(table, pool).size.should eq(5)
          rows(table.at_snapshot(before), pool).size.should eq(4)
          source.release

          twice = batch(pool, columns, [1_i64, 1_i64], [7, 8])
          expect_raises(Arrow::Error) { table.upsert([twice], on: ["id"], pool: pool) }
          twice.release
          rows(table, pool).size.should eq(5)
        end
      end

      it "feeds changes, with inlining limit #{inline}" do
        with_lake(inline: inline) do |lake, pool, _|
          table = lake.create_table("main", "t", schema(id: DT.int64, v: DT.int32))
          a = append(table, pool, [1_i64, 2_i64, 3_i64], [1, 2, 3])
          b = table.update({"v" => 9}, where: Pred.eq("id", 2_i64), pool: pool).snapshot_id
          c = table.delete(Pred.eq("id", 3_i64), pool: pool).snapshot_id
          feed = rows_of(table.changes(a, c, pool: pool)).map { |row| {row[0], row[2], row[3], row[4]} }.sort_by!(&.to_s)
          feed.should eq([
            {a, "insert", 1_i64, 1}, {a, "insert", 2_i64, 2}, {a, "insert", 3_i64, 3},
            {b, "update_postimage", 2_i64, 9}, {b, "update_preimage", 2_i64, 2}, {c, "delete", 3_i64, 3},
          ].map { |row| {row[0].as(Scalar), row[1].as(Scalar), row[2].as(Scalar), row[3].as(Scalar)} }.sort_by!(&.to_s))
          rows_of(table.insertions(b, c, pool: pool)).size.should eq(1)
          rows_of(table.deletions(b, c, pool: pool)).size.should eq(2)
          # Moving rows to other files is no change
          lake.flush_inlined_data(pool: pool)
          lake.rewrite_data_files(delete_threshold: 0.0, pool: pool)
          rows_of(table.changes(c + 1, pool: pool)).should be_empty
          rows_of(table.changes(a, pool: pool)).size.should eq(6)
        end
      end
    end

    it "commits changes of several tables together, or none" do
      with_lake do |lake, pool, dir|
        columns = schema(id: DT.int64)
        lake.create_table("main", "a", columns)
        lake.create_table("main", "b", columns)
        append(lake.table("main", "b"), pool, [1_i64, 2_i64])
        rows = batch(pool, columns, [1_i64])
        lake.transaction(pool: pool) do |tx|
          tx.table("main", "a").append([rows])
          tx.table("main", "b").delete(Pred.eq("id", 1_i64))
        end
        rows(lake.table("main", "a"), pool).should eq([[1_i64]])
        rows(lake.table("main", "b"), pool).should eq([[2_i64]])
        before = lake.current_snapshot_id
        files = Dir.glob("#{dir}/data/**/*").size
        expect_raises(Exception, "stop") do
          lake.transaction(pool: pool) do |tx|
            tx.table("main", "a").append([rows])
            raise "stop"
          end
        end
        rows.release
        lake.current_snapshot_id.should eq(before)
        Dir.glob("#{dir}/data/**/*").size.should eq(files)
      end
    end

    {0, 5, 1000}.each do |inline|
      it "sees its own changes in a transaction, with inlining limit #{inline}" do
        with_lake(inline: inline) do |lake, pool, dir|
          columns = schema(id: DT.int64, v: DT.int32)
          table = lake.create_table("main", "t", columns, partition_by: ["bucket(2,id)"])
          append(table, pool, (0_i64...20_i64).to_a, (0...20).to_a)
          before = lake.current_snapshot_id
          extra = batch(pool, columns, (20_i64...30_i64).to_a, (20...30).to_a)
          result = lake.transaction(pool: pool) do |tx|
            t = tx.table("main", "t")
            t.append([extra])
            t.delete(Pred.in_list("id", [0_i64, 25_i64]))
            t.update({"v" => 100}, where: Pred.in_list("id", [1_i64, 2_i64, 26_i64]))
            t.update({"v" => 200}, where: Pred.eq("v", 100))
            t.delete(Pred.in_list("id", [2_i64, 27_i64]))
            t.upsert([extra], on: ["id"])
            t.delete(Pred.lt("id", 10_i64))
            t.delete(Pred.lt("id", 11_i64))
          end
          extra.release
          result.inserted.should eq(12)
          expected = (11_i64...30_i64).map { |i| [i.as(Scalar), i.to_i32.as(Scalar)] }
          rows(table, pool).should eq(expected)
          table.row_count.should eq(19)
          lake.current_snapshot_id.should eq(before + 1)
          rows(table.at_snapshot(before), pool).size.should eq(20)
          # Rows that did not outlive the transaction leave nothing behind.
          rows_of(table.insertions(before + 1, pool: pool)).count { |row| row[3] == 25_i64 }.should eq(1)
          Dir.glob("#{dir}/data/**/*.parquet").size.should eq(query(lake, "SELECT (SELECT COUNT(*) FROM ducklake_data_file) + (SELECT COUNT(*) FROM ducklake_delete_file)")[0][0])

          extra = batch(pool, columns, [1_i64], [1])
          lake.transaction(pool: pool) do |tx|
            t = tx.table("main", "t")
            t.append([extra])
            t.delete
            t.append([extra])
            t.overwrite([extra])
          end
          extra.release
          rows(table, pool).should eq([[1_i64, 1]])
          table.row_count.should eq(1)
        end
      end
    end

    it "writes one file per partition and skips files by their values" do
      with_lake do |lake, pool, dir|
        table = lake.create_table("main", "t", schema(id: DT.int64, k: DT.utf8_view, d: DT.date32), partition_by: ["k", "month(d)", "bucket(4,id)"], sort_by: [SQL::SortKey.new("id", descending: true, nulls_first: false)])
        append(table, pool, (0_i64...60_i64).to_a, (0...60).map { |i| i % 3 == 0 ? nil : "k/#{i % 3}" }, (0...60).map { |i| 19_723 + i % 2 * 31 })
        table.data_files.size.should be > 6
        Dir.glob("#{dir}/data/**/month=2/**/*.parquet").should_not be_empty
        rows(table, pool).size.should eq(60)
        plan = table.plan_scan(predicates: [Pred.eq("k", "k/1")])
        plan.describe.should contain("pruned_files=")
        matching(table, pool, Pred.eq("k", "k/1")).size.should eq(20)
        matching(table, pool, Pred.is_null("k")).size.should eq(20)
        matching(table, pool, Pred.eq("id", 17_i64)).size.should eq(1)
        table.plan_scan(predicates: [Pred.eq("id", 17_i64)]).files.size.should be < table.data_files.size // 2
        table.delete(Pred.eq("k", "k/2"), pool: pool).deleted.should eq(20)
        lake.set_partitioning("main", "t", [] of String)
        append(table, pool, [100_i64], ["z"], [0])
        rows(table, pool).size.should eq(41)
        lake.merge_adjacent_files(pool: pool)
        rows(table, pool).size.should eq(41)
      end
    end

    it "keeps bounds correct with NaN" do
      with_lake do |lake, pool, _|
        table = lake.create_table("main", "t", schema(id: DT.int64, f: DT.float64))
        append(table, pool, [1_i64, 2_i64], [Float64::NAN, 1.0])
        append(table, pool, [3_i64], [5.0])
        # NaN is greater than every number, as in DuckDB
        matching(table, pool, Pred.gt("f", 4.0)).size.should eq(2)
        table.plan_scan(predicates: [Pred.gt("f", 4.0)]).files.size.should eq(2)
        table.plan_scan(predicates: [Pred.lt("f", 0.0)]).files.size.should eq(0)
        query(lake, "SELECT contains_nan, max_value FROM ducklake_file_column_stats WHERE column_id = 2 ORDER BY data_file_id").should eq([[1_i64, "1.0"], [0_i64, "5.0"]])
      end
    end

    it "writes deletion vectors when asked, and Parquet delete files otherwise" do
      {"true" => "puffin", "false" => "parquet"}.each do |option, format|
        with_lake do |lake, pool, _|
          table = lake.create_table("main", "t", schema(id: DT.int64))
          lake.set_option("write_deletion_vectors", option)
          append(table, pool, (0_i64...1000_i64).to_a)
          snapshots = (1..3).map { |i| table.delete(Pred.lt("id", i * 100_i64), pool: pool).snapshot_id }
          # One file replaces the ones before it, and dates every deletion.
          table.delete_files.map { |file| {file.format, file.delete_count, file.partial_max} }.should eq([{format, 300, snapshots[-1]}])
          rows(table, pool).size.should eq(700)
          rows(table.at_snapshot(snapshots[0]), pool).size.should eq(900)
          rows(table.at_snapshot(snapshots[1]), pool).size.should eq(800)
          rows_of(table.deletions(snapshots[1], snapshots[1], pool: pool)).size.should eq(100)
          lake.expire_snapshots(older_than_snapshot_id: snapshots[1])
          rows(table.at_snapshot(snapshots[1]), pool).size.should eq(800)
          rows(table, pool).size.should eq(700)
        end
      end
    end

    it "adds Parquet files that it did not write" do
      with_lake do |lake, pool, dir|
        table = lake.create_table("main", "t", schema(id: DT.int64, name: DT.utf8_view, k: DT.int32))
        Dir.mkdir_p("#{dir}/other/k=5")
        other = batch(pool, schema(NAME: DT.utf8_view, id: DT.int32), ["x", "y"], [1, 2])
        ::File.open("#{dir}/other/k=5/a.parquet", "w") { |io| Arrow::Parquet::Writer.write_batches([other], other.schema, io) }
        other.release
        path = "#{dir}/other/k=5/a.parquet"
        table.add_files([path], hive_partitioning: true, pool: pool)
        rows(table, pool).should eq([[1_i64, "x", 5], [2_i64, "y", 5]])
        matching(table, pool, Pred.eq("k", 5)).size.should eq(2)
        table.rename_column("name", "label")
        table.delete(Pred.eq("label", "x"), pool: pool)
        rows(table, pool).should eq([[2_i64, "y", 5]])
        lake.merge_adjacent_files(pool: pool)
        lake.rewrite_data_files(delete_threshold: 0.0, pool: pool)
        rows(table, pool).should eq([[2_i64, "y", 5]])
        expect_raises(Arrow::Error) { table.add_files([path], hive_partitioning: false, pool: pool) }
        expect_raises(NotFoundError) { table.add_files(["#{dir}/none.parquet"], pool: pool) }
      end
    end

    it "keeps files that the table knows by a path over a link" do
      with_lake do |lake, pool, dir|
        lake.create_table("main", "t", schema(id: DT.int64))
        table = lake.table("main", "t")
        append(table, pool, [1_i64, 2_i64])
        ::File.symlink("#{dir}/data", "#{dir}/link")
        ::File.copy(Dir.glob("#{dir}/data/main/t/*.parquet")[0], "#{dir}/data/other.parquet")
        table.add_files(["#{dir}/link/other.parquet", "#{dir}/link/./other.parquet"], pool: pool)
        lake.delete_orphaned_files(older_than: Time.utc + 1.day).should be_empty
        rows(table, pool).should eq([[1_i64], [1_i64], [2_i64], [2_i64]])
      end
    end

    it "compacts, expires and cleans up" do
      with_lake do |lake, pool, dir|
        table = lake.create_table("main", "t", schema(id: DT.int64))
        ids = (0_i64...8_i64).map { |i| append(table, pool, [i * 2, i * 2 + 1]) }
        lake.merge_adjacent_files(pool: pool)
        table.data_files.size.should eq(1)
        rows(table.at_snapshot(ids[2]), pool).size.should eq(6)
        table.delete(Pred.lt("id", 10_i64), pool: pool)
        lake.rewrite_data_files(delete_threshold: 0.5, pool: pool)
        table.delete_files.should be_empty
        rows(table, pool).size.should eq(6)
        rows(table.at_snapshot(ids[2]), pool).size.should eq(6)

        lake.expire_snapshots(older_than_snapshot_id: 3, dry_run: true).size.should eq(3)
        lake.expire_snapshots(older_than_snapshot_id: lake.current_snapshot_id)
        lake.snapshots.size.should eq(1)
        expect_raises(NotFoundError) { table.at_snapshot(ids[2]) }
        lake.cleanup_old_files(older_than: Time.utc + 1.hour).should_not be_empty
        ::File.write("#{dir}/data/main/t/stray.parquet", "x")
        lake.delete_orphaned_files(older_than: Time.utc + 1.hour).map { |path| ::File.basename(path) }.should eq(["stray.parquet"])
        # A writer that was killed in the middle of a file
        ::File.write("#{dir}/data/main/t/half.parquet.tmp.0123456789ab", "x")
        lake.delete_orphaned_files(older_than: Time.utc - 1.hour).should be_empty
        lake.delete_orphaned_files(older_than: Time.utc + 1.hour).should eq(["#{dir}/data/main/t/half.parquet.tmp.0123456789ab"])
        Dir.children("#{dir}/data/main/t").size.should eq(1)
        Dir.glob("#{dir}/data/**/*.parquet").size.should eq(1)
        rows(table, pool).size.should eq(6)
        lake.checkpoint(pool: pool)
        rows(table, pool).size.should eq(6)
      end
    end

    it "releases the rows of all partitions if a file cannot be written" do
      with_lake do |lake, pool, dir|
        table = lake.create_table("main", "t", schema(id: DT.int64, p: DT.int32), partition_by: ["p"])
        # no directory can be made for the second partition
        Dir.mkdir_p("#{dir}/data/main/t")
        ::File.write("#{dir}/data/main/t/p=1", "")
        expect_raises(StorageError) { append(table, pool, (0_i64...4_i64).to_a, [0, 1, 2, 3]) }
        pool.used_bytes.should eq(0)
        Dir.glob("#{dir}/data/**/*.parquet").should be_empty
        table.data_files.should be_empty
      end
    end

    it "expires snapshots between others, and keeps what those need" do
      with_lake do |lake, pool, _|
        table = lake.create_table("main", "t", schema(id: DT.int64))
        random = Random.new(3)
        expected = {} of Int64 => Array(Array(Scalar))
        450.times do |i|
          i % 3 == 2 ? table.delete(Pred.gte("id", (i - random.rand(6)).to_i64), pool: pool) : append(table, pool, [i.to_i64])
          expected[lake.current_snapshot_id] = [] of Array(Scalar)
        end
        kept = [expected.keys.last]
        # more gaps than one condition has, and then only some
        {2, 40}.each do |every|
          ids = expected.keys.reject { |id| id % every == 0 || id == kept[0] }
          expected.each_key { |id| expected[id] = rows(table.at_snapshot(id), pool) if every == 2 && id % 40 == 0 || id == kept[0] }
          lake.expire_snapshots(snapshot_ids: ids)
          ids.each { |id| expected.delete(id) }
          expected.each { |id, found| rows(table.at_snapshot(id), pool).should eq(found) if id % 40 == 0 || id == kept[0] }
          query(lake, <<-SQL).should eq([[0]])
            SELECT COUNT(*) FROM ducklake_data_file WHERE end_snapshot IS NOT NULL
            AND NOT EXISTS (SELECT 1 FROM ducklake_snapshot WHERE snapshot_id >= begin_snapshot AND snapshot_id < end_snapshot)
            SQL
        end
      end
    end

    it "deletes no files if the store names them in another way than the catalog" do
      with_lake do |lake, pool, dir|
        lake.create_table("main", "t", schema(id: DT.int64))
        append(lake.table("main", "t"), pool, [1_i64])
        # It lists `/x` as `x`.
        store = ::ObjectStore::LocalObjectStore.new("/")
        other = Arrow::DuckLake.open_sqlite("#{dir}/lake.sqlite", store: store)
        expect_raises(DuckLakeError, "store_root") { other.delete_orphaned_files(older_than: Time.utc + 1.hour) }
        other.close
        rows(lake.table("main", "t"), pool).should eq([[1]])

        rooted = Arrow::DuckLake.open_sqlite("#{dir}/lake.sqlite", store: store, store_root: "/")
        ::File.write("#{dir}/data/main/t/stray.parquet", "x")
        rooted.delete_orphaned_files(older_than: Time.utc + 1.hour).should eq(["#{dir}/data/main/t/stray.parquet"])
        rows(rooted.table("main", "t"), pool).should eq([[1]])
        rooted.close
      end
    end

    it "counts rows again when files leave a table, as DuckDB does not count those it flushes" do
      with_lake(inline: 2) do |lake, pool, _|
        table = lake.create_table("main", "t", schema(id: DT.int64))
        append(table, pool, (1_i64..40_i64).to_a)
        append(table, pool, [100_i64])
        counted = -> { query(lake, "SELECT record_count, file_size_bytes = (SELECT sum(file_size_bytes) FROM ducklake_data_file WHERE end_snapshot IS NULL) FROM ducklake_table_stats") }
        lose = -> { lake.backend.write(&.exec("UPDATE ducklake_table_stats SET record_count = 1, file_size_bytes = 1")) }
        table.delete(Pred.lt("id", 40))
        lose.call
        lake.rewrite_data_files("main", "t", delete_threshold: 0.5, pool: pool)
        counted.call.should eq([[2, 1]])
        append(table, pool, (1_i64..5_i64).to_a)
        lose.call
        table.delete(Pred.gte("id", 40))
        # with the deleted row that the database still holds, and that a flush writes to a file
        counted.call.should eq([[6, 1]])
        append(table, pool, [7_i64])
        # the bounds of one of six rows are none of the table
        query(lake, "SELECT count(*) FROM ducklake_table_column_stats").should eq([[0]])
        rows(table, pool).should eq([[1_i64], [2_i64], [3_i64], [4_i64], [5_i64], [7_i64]])
        # DuckDB refuses to drop files that have more rows than the table
        lake.flush_inlined_data("main", "t", pool: pool)
        query(lake, "SELECT record_count FROM ducklake_table_stats UNION ALL SELECT sum(record_count) FROM ducklake_data_file WHERE end_snapshot IS NULL").should eq([[7], [7]])
      end
    end

    it "advances the number of the next file with the statistics of a table, by which DuckDB keeps them" do
      with_lake(inline: 0) do |lake, pool, _|
        table = lake.create_table("main", "t", schema(id: DT.int64))
        append(table, pool, [1_i64, 2_i64])
        append(table, pool, [3_i64, 4_i64, 5_i64])
        before = lake.current_snapshot.next_file_id
        table.delete(Pred.gt("id", 2_i64))
        lake.current_snapshot.next_file_id.should eq(before + 1)

        # DuckDB keeps files without any row left, and a rewrite only removes them
        append(table, pool, [6_i64, 7_i64])
        file = table.data_files.last
        writer = SQL::FileWriter.new(lake.storage, table.state, SQL::Settings.new({} of String => String), pool)
        lake.commit do |commit|
          SQL::DataFiles.insert_deletes(commit, table.state, writer.write_deletes(file, [0_i64, 1_i64]), file.data_file_id)
          commit.changes.add("deleted_from_table", table.state.info.table_id)
        end
        before = lake.current_snapshot.next_file_id
        lake.rewrite_data_files("main", "t", delete_threshold: 0.0, pool: pool)
        table.data_files.size.should eq(1)
        lake.current_snapshot.next_file_id.should eq(before + 1)
        rows(table, pool).should eq([[1_i64], [2_i64]])
      end
    end

    it "gives statistics from the catalog" do
      with_lake do |lake, pool, _|
        table = lake.create_table("main", "t", schema(id: DT.int64, s: DT.utf8_view))
        append(table, pool, [5_i64, 1_i64], ["b", nil])
        append(table, pool, [-3_i64], ["a"])
        stats = table.statistics
        {stats.row_count, stats.file_count}.should eq({3, 2})
        id, text = stats.column_statistics["id"], stats.column_statistics["s"]
        {id.min_value, id.max_value, id.null_count}.should eq({"-3", "5", 0})
        {text.min_value, text.max_value, text.null_count}.should eq({"a", "b", 1})

        # Columns added after older files account for their rows via null count or initial default.
        lake.add_column("main", "t", "n", DT.int64)
        lake.add_column("main", "t", "v", DT.int64, default: 42_i64)
        append(table, pool, [10_i64], ["c"], [7_i64], [5_i64])
        evolved = table.statistics
        col_n = evolved.column_statistics["n"]
        col_v = evolved.column_statistics["v"]
        {col_n.null_count, col_n.min_value, col_n.max_value}.should eq({3_i64, "7", "7"})
        {col_v.null_count, col_v.min_value, col_v.max_value}.should eq({0_i64, "5", "42"})
      end
    end

    it "keeps statistics unknown when stats were skipped, even after column rename or default change" do
      with_lake do |lake, pool, _|
        table = lake.create_table("main", "t", schema(id: DT.int64, val: DT.int64))
        lake.set_option("skip_stats_columns", "val", schema: "main", table: "t")
        append(table, pool, [1_i64, 2_i64, 3_i64], [100_i64, 500_i64, 900_i64])
        # Before rename: stats for `val` are unknown (nil)
        s0 = table.statistics.column_statistics["val"]
        {s0.null_count, s0.min_value, s0.max_value}.should eq({nil, nil, nil})
        # After rename: must still be unknown, not falsely treated as newly added nulls
        lake.rename_column("main", "t", "val", "val2")
        s1 = table.statistics.column_statistics["val2"]
        {s1.null_count, s1.min_value, s1.max_value}.should eq({nil, nil, nil})
        # After setting default: must still be unknown, not falsely reported as 42..42
        lake.set_column_default("main", "t", "val2", 42_i64)
        s2 = table.statistics.column_statistics["val2"]
        {s2.null_count, s2.min_value, s2.max_value}.should eq({nil, nil, nil})
      end
    end

    it "redoes changes that lose a race and never loses one" do
      with_lake(inline: 3) do |lake, pool, dir|
        table = lake.create_table("main", "t", schema(id: DT.int64, v: DT.int64))
        append(table, pool, [0_i64], [0_i64])
        done = Channel(Exception?).new
        lakes = Array.new(4) { Arrow::DuckLake.open_sqlite("#{dir}/lake.sqlite", max_retries: 1000) }
        lakes.each_with_index do |other, i|
          spawn do
            mine = other.table("main", "t")
            5.times do |n|
              append(mine, Arrow::MemoryPool.default, [100_i64 * i + n + 1], [1_i64])
              mine.update(where: Pred.eq("id", 0_i64)) do |batch|
                count = SQL::Scalars.get(batch.columns[1], 0).as(Int64) + 1
                Arrow::RecordBatch.new(schema(v: DT.int64), [Arrow::Int64Array.from_values([count])] of Arrow::ColumnArray)
              end
            end
            done.send(nil)
          rescue ex
            done.send(ex)
          end
        end
        4.times { done.receive.try { |error| raise error } }
        lakes.each(&.close)
        found = rows(table, pool)
        found.size.should eq(21)
        found[0].should eq([0_i64, 20_i64])
      end
    end

    it "raises when another writer keeps changing the same rows" do
      with_lake do |lake, pool, dir|
        lake.create_table("main", "t", schema(id: DT.int64))
        append(lake.table("main", "t"), pool, [1_i64, 2_i64])
        stubborn = Arrow::DuckLake.open_sqlite("#{dir}/lake.sqlite", max_retries: 2)
        attempts = 0
        expect_raises(ConflictError) do
          stubborn.transaction(pool: pool) do |tx|
            attempts += 1
            tx.table("main", "t").delete(Pred.eq("id", 1_i64))
            append(lake.table("main", "t"), pool, [2_i64 + attempts])
            lake.table("main", "t").delete(Pred.eq("id", 2_i64 + attempts), pool: pool)
            lake.rename_column("main", "t", lake.table("main", "t").columns[0].name, "id#{attempts}")
            lake.rename_column("main", "t", "id#{attempts}", "id")
          end
        end
        attempts.should eq(3)
        stubborn.close
      end
    end

    it "reports missing and damaged files" do
      with_lake do |lake, pool, dir|
        table = lake.create_table("main", "t", schema(id: DT.int64))
        append(table, pool, [1_i64, 2_i64])
        table.delete(Pred.eq("id", 1_i64), pool: pool)
        delete_file = table.delete_files[0].path
        ::File.write(delete_file, "PAR1 this is no Parquet file")
        expect_raises(Arrow::Error) { rows(table, pool) }
        ::File.delete(delete_file)
        expect_raises(Arrow::Error) { rows(table, pool) }
        ::File.delete(table.data_files[0].path)
        expect_raises(NotFoundError) { rows(table, pool) }
        DB.open("sqlite3://#{dir}/lake.sqlite", &.exec("UPDATE ducklake_data_file SET path = ''"))
        # what was read of the snapshot before stays valid
        table.data_files.size.should eq(1)
        fresh = Arrow::DuckLake.open_sqlite("#{dir}/lake.sqlite")
        expect_raises(DuckLakeError, "Corrupt") { fresh.table("main", "t").data_files }
        fresh.close
      end
    end
  end
end
