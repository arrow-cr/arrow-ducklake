require "./sql_helper"

module Arrow::DuckLake
  private FUTURE = 1.day

  private def self.parquet_files(dir : String) : Array(String)
    Dir.glob("#{dir}/**/*.parquet").sort!
  end

  describe "upkeep of the files of a lake" do
    it "keeps files that the lake knows by another name" do
      with_lake do |lake, pool, dir|
        table = lake.create_table("main", "t", schema(id: DT.int64))
        append(table, pool, [1_i64])
        ::File.copy(parquet_files("#{dir}/data")[0], "#{dir}/data/main/t/real.parquet")
        ::File.symlink("#{dir}/data/main/t/real.parquet", "#{dir}/alias.parquet")
        table.add_files(["#{dir}/alias.parquet"], pool: pool)
        lake.delete_orphaned_files(older_than: Time.utc + FUTURE).should be_empty
        rows(table, pool).should eq([[1_i64], [1_i64]])
      end
    end

    it "keeps files that the lake knows by a path of another directory or another scheme" do
      with_lake do |lake, pool, dir|
        table = lake.create_table("main", "t", schema(id: DT.int64))
        append(table, pool, [1_i64])
        ::File.copy(parquet_files("#{dir}/data")[0], "#{dir}/data/own.parquet")
        Dir.cd("#{dir}/data") { table.add_files(["own.parquet"], pool: pool) }
        rows(table, pool).should eq([[1_i64], [1_i64]])
        # as another client wrote it
        lake.backend.write(&.exec("UPDATE ducklake_data_file SET path = 'own.parquet' WHERE path LIKE '%own.parquet'"))
        lake.delete_orphaned_files(older_than: Time.utc + FUTURE).should be_empty
      end
      with_directory do |dir|
        with_checked_pool do |pool|
          store = ::ObjectStore::MemoryObjectStore.new
          lake = DuckLake.open_sqlite("#{dir}/lake.sqlite", data_path: "s3://bucket/lake/", store: store, data_inlining_row_limit: 0)
          table = lake.create_table("main", "t", schema(id: DT.int64))
          append(table, pool, [1_i64])
          store.put("lake/own.parquet", store.get(store.list("lake/")[0]))
          table.add_files(["s3://bucket/lake/own.parquet"], pool: pool)
          lake.close
          lake = DuckLake.open_sqlite("#{dir}/lake.sqlite", data_path: "s3a://bucket/lake/", store: store, override_data_path: true)
          lake.delete_orphaned_files(older_than: Time.utc + FUTURE).should be_empty
          store.put("lake/main/t/stray.parquet", Bytes[1])
          lake.delete_orphaned_files(older_than: Time.utc + FUTURE).should eq(["s3a://bucket/lake/main/t/stray.parquet"])
          store.list("lake/").size.should eq(2)
          lake.close
        end
      end
    end

    it "leaves other lakes in the same place alone" do
      with_lake do |lake, pool, dir|
        append(lake.create_table("main", "t", schema(id: DT.int64)), pool, [1_i64])
        {"#{dir}/data/", "#{dir}/data/main/", "#{dir}/data/main/inner/"}.each_with_index do |path, i|
          other = DuckLake.open_sqlite("#{dir}/other#{i}.sqlite", data_path: path, data_inlining_row_limit: 0)
          table = other.create_table("main", "u#{i}", schema(id: DT.int64))
          append(table, pool, [2_i64])
          ::File.write("#{path}main/u#{i}/half.parquet.tmp.0123456789ab", "x")
          before = Dir.glob("#{dir}/data/**/*").sort!
          lake.delete_orphaned_files(older_than: Time.utc + FUTURE).should be_empty
          Dir.glob("#{dir}/data/**/*").sort!.should eq(before)
          other.delete_orphaned_files(older_than: Time.utc + FUTURE).should eq(["#{path}main/u#{i}/half.parquet.tmp.0123456789ab"])
          rows(table, pool).should eq([[2_i64]])
          other.close
        end
        rows(lake.table("main", "t"), pool).should eq([[1_i64]])
      end
    end

    it "joins files once, however well they compress, without having all rows in memory" do
      with_lake do |lake, pool, _|
        table = lake.create_table("main", "t", schema(id: DT.int64, v: DT.int64))
        lake.set_option("target_file_size", 200_000)
        lake.set_option("parquet_row_group_size", 1_000)
        first = lake.current_snapshot_id
        10.times { |i| append(table, pool, (0_i64...4_000_i64).map(&.+(i * 4_000)).to_a, Array.new(4_000, 7_i64)) }
        table.delete(Pred.lt("id", 10_i64), pool: pool)
        small = Arrow::MemoryPool.new(limit_bytes: 400_000) # half of the values
        lake.merge_adjacent_files(pool: small).files_processed.should eq(9)
        lake.merge_adjacent_files(pool: small).files_processed.should eq(0)
        lake.rewrite_data_files(delete_threshold: 0.0, pool: small)
        small.used_bytes.should eq(0)
        lake.merge_adjacent_files(pool: small)
        table.data_files.size.should eq(1)
        lake.merge_adjacent_files(pool: small).files_processed.should eq(0)
        rows(table, pool).should eq((10_i64...40_000_i64).map { |id| [id, 7_i64] })
        10.times { |i| table.at_snapshot(first + i + 1).row_count.should eq((i + 1) * 4_000) }
        rows(table.at_snapshot(first + 3), pool).map(&.[0]).should eq((0_i64...12_000_i64).to_a)
      end
    end

    it "returns the files that it deleted, and keeps those that the lake got back" do
      with_lake do |lake, pool, dir|
        table = lake.create_table("main", "t", schema(id: DT.int64))
        append(table, pool, [1_i64])
        file = parquet_files("#{dir}/data")[0]
        table.delete(pool: pool)
        append(table, pool, [2_i64])
        table.delete(pool: pool)
        lake.expire_snapshots(older_than: Time.utc + FUTURE)
        table.add_files([file], pool: pool)
        other = parquet_files("#{dir}/data").reject(file)
        lake.cleanup_old_files(older_than: Time.utc + FUTURE, dry_run: true).should eq(other)
        lake.cleanup_old_files(older_than: Time.utc + FUTURE).should eq(other)
        parquet_files("#{dir}/data").should eq([file])
        rows(table, pool).should eq([[1_i64]])
        lake.cleanup_old_files(older_than: Time.utc + FUTURE).should be_empty
      end
    end
  end
end
