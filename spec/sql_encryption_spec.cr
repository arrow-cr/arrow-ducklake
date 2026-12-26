require "./sql_helper"

private alias SQL = Arrow::DuckLake::SQL

private KEY = SQL::EncryptionKey.new("0123456789abcdef".to_slice)

# Returns a store that reads `path` with `key`.
private def decrypting(path : String, key : SQL::EncryptionKey = KEY) : SQL::DecryptingStore
  SQL::DecryptingStore.new(ObjectStore::LocalObjectStore.new("/")).tap(&.add(path, key))
end

private def read_rows(store : ObjectStore, path : String, pool : Arrow::MemoryPool) : Array(Array(Scalar))
  dataset = Arrow::Dataset::ParquetDataset.from_paths(store, [path], schema: schema(i: DT.int32, s: DT.utf8))
  rows_of(dataset.read_batches(pool: pool)).sort_by!(&.[0].as(Int32))
end

private def data_files(dir : String) : Array(String)
  Dir.glob("#{dir}/data/**/*.parquet").sort!
end

module Arrow::DuckLake
  describe "Encrypted lakes" do
    it "are read as DuckDB wrote them, at every snapshot" do
      with_directory do |dir|
        with_checked_pool do |pool|
          lake = Arrow::DuckLake.open_sqlite(restore("duckdb-encrypted", dir), data_path: "#{dir}/data/", override_data_path: true)
          lake.encrypted?.should be_true
          JSON.parse(::File.read("#{FIXTURES}/duckdb-encrypted/expected.json")).as_a.each do |expected|
            batches = lake.table("main", "t").at_snapshot(expected[0].as_i64).read_batches(pool: pool)
            found = rows_of(batches)
            numbers = found.map(&.[0].as(Int32).to_i64)
            [found.size.to_i64, numbers.empty? ? nil : numbers.sum, found.map(&.[1]).uniq!.size.to_i64].should eq(expected.as_a[1, 3].map(&.as_i64?))
          end
          # and are changed further
          table = lake.table("main", "t")
          table.delete(Pred.gte("i", 20))
          rows(table, pool, ["i", "s"]).should eq((0...20).reject { |i| i % 10 == 3 || i % 10 == 4 }.map { |i| [i, "v#{i % 7}"] })
          lake.close
        end
      end
    end

    it "forget the keys of deleted files" do
      with_directory do |dir|
        with_checked_pool do |pool|
          lake = Arrow::DuckLake.open_sqlite("#{dir}/lake.sqlite", data_path: "#{dir}/data/", data_inlining_row_limit: 0, encrypted: true)
          table = lake.create_table("main", "t", schema(id: DT.int64))
          3.times { |i| append(table, pool, [i.to_i64]) }
          lake.merge_adjacent_files(pool: pool)
          keys = -> { lake.storage.files.as(SQL::DecryptingStore).keys }
          keys.call.should eq(4)
          lake.expire_snapshots(older_than: Time.utc + 1.day)
          lake.cleanup_old_files(older_than: Time.utc + 1.day).size.should eq(3)
          keys.call.should eq(1)
          rows(table, pool).should eq([[0_i64], [1_i64], [2_i64]])
          lake.close
        end
      end
    end

    {0, 10}.each do |inline|
      it "are written with a key for every file, with inlining limit #{inline}" do
        with_directory do |dir|
          with_checked_pool do |pool|
            lake = Arrow::DuckLake.open_sqlite("#{dir}/lake.sqlite", data_path: "#{dir}/data/", data_inlining_row_limit: inline, encrypted: true)
            table = lake.create_table("main", "t", schema(id: DT.int64, p: DT.int32, s: DT.utf8_view), partition_by: ["p"])
            append(table, pool, (0_i64...50_i64).to_a, (0...50).map(&.% 2), (0...50).map { |i| "secret #{i % 3}" })
            append(table, pool, [100_i64], [1], ["secret"])
            before = lake.current_snapshot_id
            lake.transaction(pool: pool) do |tx|
              tx.add_column("main", "t", "x", DT.int32, default: 5)
              tx.table("main", "t").update({"s" => "changed"}, where: Pred.lt("id", 5))
              tx.table("main", "t").delete(Pred.and(Pred.eq("p", 1), Pred.lt("id", 20)))
            end
            expected = (0_i64...50_i64).to_a.push(100_i64).reject { |id| id.odd? && id < 20 }
              .map { |id| [id, id.odd? || id == 100 ? 1 : 0, id < 5 ? "changed" : id == 100 ? "secret" : "secret #{id % 3}", 5] }
            check = -> do
              rows(table, pool).should eq(expected)
              matching(table, pool, Pred.eq("s", "changed")).size.should eq(3)
              rows(table.at_snapshot(before), pool).size.should eq(51)
            end
            check.call
            lake.flush_inlined_data(pool: pool)
            check.call
            lake.rewrite_data_files("main", "t", delete_threshold: 0.0, pool: pool)
            lake.merge_adjacent_files("main", "t", pool: pool)
            check.call
            lake.close
            # nothing is in memory now
            lake = Arrow::DuckLake.open_sqlite("#{dir}/lake.sqlite")
            table = lake.table("main", "t")
            check.call

            data_files(dir).each do |path|
              bytes = ::File.read(path)
              {bytes[0, 4], bytes[-4, 4]}.should eq({"PARE", "PARE"})
              bytes.includes?("secret").should be_false
            end
            keys = query(lake, "SELECT encryption_key FROM ducklake_data_file UNION ALL SELECT encryption_key FROM ducklake_delete_file").map(&.[0].as(String))
            keys.uniq.size.should eq(keys.size)
            keys.each { |key| Base64.decode(key).size.should eq(32) }
            table.data_files.inspect.should_not contain(keys[0])
            expect_raises(Arrow::UnsupportedError, "ncrypt") { table.add_files(["#{dir}/data/x.parquet"]) }
            lake.close
          end
        end
      end
    end

    it "omit bloom filters and keep single-page dictionary chunks for DuckDB compatibility" do
      with_directory do |dir|
        with_checked_pool do |pool|
          lake = Arrow::DuckLake.open_sqlite("#{dir}/lake.sqlite", data_path: "#{dir}/data/", data_inlining_row_limit: 0, encrypted: true)
          table = lake.create_table("main", "t", schema(id: DT.int64, s: DT.utf8_view))
          opts = Arrow::Parquet::WriterOptions.new(
            use_dictionary: true,
            bloom_filter_columns: ["s"],
            page_size: 256,
            page_rows: 10,
          )
          n = 200
          batch = Arrow::RecordBatch.new(
            table.schema,
            [
              Arrow::Int64Array.from_values((0_i64...n.to_i64).to_a, pool: pool),
              Arrow::Utf8ViewArray.from_values((0...n).map { |i| "val_#{i % 5}" }, pool: pool),
            ] of Arrow::ColumnArray,
          )
          begin
            table.append([batch], pool: pool, options: opts)
          ensure
            batch.release
          end
          rows(table, pool).size.should eq(n)
          lake.close
        end
      end
    end

    it "have deletion vectors that are not encrypted" do
      with_lake do |lake, pool, dir|
        table = lake.create_table("main", "t", schema(id: DT.int64))
        lake.set_option("write_deletion_vectors", "true")
        append(table, pool, (0_i64...10_i64).to_a)
        table.delete(Pred.lt("id", 4_i64), pool: pool)
        table.delete_files.map(&.format).should eq(["puffin"])
        # The specification has a key for them, which does not matter.
        DB.open("sqlite3://#{dir}/lake.sqlite", &.exec("UPDATE ducklake_delete_file SET encryption_key = ?", Base64.strict_encode("x" * 32)))
        other = Arrow::DuckLake.open_sqlite("#{dir}/lake.sqlite")
        table = other.table("main", "t")
        rows(table, pool).size.should eq(6)
        rows_of(table.deletions(other.current_snapshot_id, other.current_snapshot_id, pool: pool)).size.should eq(4)
        table.delete(Pred.lt("id", 5_i64), pool: pool)
        rows(table, pool).size.should eq(5)
        other.close
      end
    end

    it "show the values of partitions in paths only when asked" do
      with_directory do |dir|
        with_checked_pool do |pool|
          lake = Arrow::DuckLake.open_sqlite("#{dir}/lake.sqlite", data_path: "#{dir}/data/", encrypted: true, data_inlining_row_limit: 0)
          table = lake.create_table("main", "t", schema(id: DT.int64), partition_by: ["id"])
          append(table, pool, [1_i64])
          lake.set_option("hive_file_pattern", "true")
          append(table, pool, [2_i64])
          data_files(dir).map { |path| ::File.basename(::File.dirname(path)) }.sort!.should eq(["id=2", "t"])
          rows(table, pool).should eq([[1], [2]])
          lake.close
        end
      end
    end

    it "say so when a key is wrong or missing" do
      with_directory do |dir|
        with_checked_pool do |pool|
          lake = Arrow::DuckLake.open_sqlite("#{dir}/lake.sqlite", data_path: "#{dir}/data/", encrypted: true, data_inlining_row_limit: 0)
          append(lake.create_table("main", "t", schema(id: DT.int64)), pool, [1_i64])
          lake.close
          {Base64.strict_encode("x" * 32) => /key is wrong/, "AAAA" => /16, 24 or 32/, "%" => /Base64/, nil => /arquet/}.each do |key, message|
            DB.open("sqlite3://#{dir}/lake.sqlite", &.exec("UPDATE ducklake_data_file SET encryption_key = ?", key))
            lake = Arrow::DuckLake.open_sqlite("#{dir}/lake.sqlite")
            expect_raises(Arrow::Error, message) { rows(lake.table("main", "t"), pool) }
            lake.close
          end
        end
      end
    end
  end

  describe SQL::DecryptedFile do
    {"gcm", "ctr", "prefix"}.each do |name|
      it "reads a file of another writer (#{name})" do
        path = "#{FIXTURES}/encrypted-parquet/#{name}.parquet"
        with_checked_pool do |pool|
          read_rows(decrypting(path), path, pool).should eq((0...200).map { |i| [i, "v#{i % 7}"] })
        end
      end
    end

    it "gives the same bytes however they are read" do
      path = "#{FIXTURES}/encrypted-parquet/gcm.parquet"
      store = decrypting(path)
      whole = store.get(path)
      whole.size.should eq(::File.size(path))
      random = Random.new(1)
      200.times do
        offset, length = random.rand(whole.size), random.rand(300)
        store.get_range(path, offset.to_i64, length.to_i64).should eq(whole[offset, Math.min(length, whole.size - offset)])
      end
      store.open_read_io(path).getb_to_end.should eq(whole)
    end

    it "refuses a file whose additional data it cannot know" do
      path = "#{FIXTURES}/encrypted-parquet/foreign.parquet"
      expect_raises(Arrow::UnsupportedError, "AAD prefix") { decrypting(path).get(path) }
    end

    it "raises for damaged and shortened files" do
      with_directory do |dir|
        original = ::File.read("#{FIXTURES}/encrypted-parquet/gcm.parquet").to_slice
        path = "#{dir}/x.parquet"
        random = Random.new(2)
        with_checked_pool do |pool|
          150.times do |i|
            # GCM notices every change; page indexes are not read
            bytes = original.dup
            i.even? ? (bytes[4 + random.rand(bytes.size - 4)] ^= (1 + random.rand(255)).to_u8) : (bytes = bytes[0, random.rand(bytes.size)])
            ::File.write(path, bytes)
            begin
              read_rows(decrypting(path), path, pool)
              i.even?.should be_true
            rescue Arrow::Error
            end
          end
        end
      end
    end
  end
end
