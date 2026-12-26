require "./sql_helper"

module Arrow::DuckLake
  private def self.damaged(bytes : Bytes, random : Random, & : Bytes ->) : Nil
    300.times do
      copy = bytes.dup
      random.rand(1..3).times { copy[random.rand(copy.size)] = random.rand(256).to_u8 }
      yield random.rand(4) == 0 ? copy[0, random.rand(copy.size)] : copy
    end
  end

  describe SQL::Puffin do
    it "encodes and decodes deletion vectors" do
      dense = (0_i64...200_000_i64).reject { |i| i % 5 == 0 }.to_a
      [[] of Int64, [0_i64], [1_i64, 65_535_i64, 65_536_i64, 5_000_000_000], dense].each do |positions|
        SQL::Puffin.read(SQL::Puffin.write(positions), 6_000_000_000).should eq(positions.map { |position| {position, nil} })
      end
      positions, snapshots = [1_i64, 2_i64, 3_i64, 9_i64], [7_i64, 5_i64, 7_i64, 6_i64]
      file = SQL::Puffin.write(positions, snapshots, "a.parquet")
      SQL::Puffin.read(file, 10_i64).should eq(positions.zip(snapshots))
      expect_raises(DuckLakeError, "not in the data file") { SQL::Puffin.read(file, 9_i64) }
    end

    it "reads run containers" do
      # One bitmap with one run container: 10..14
      body = IO::Memory.new
      body.write(Bytes[0xd1, 0xd3, 0x39, 0x64])
      body.write_bytes(1_u64, IO::ByteFormat::LittleEndian)
      body.write_bytes(0_u32, IO::ByteFormat::LittleEndian)
      body.write_bytes(12_347_u32, IO::ByteFormat::LittleEndian)
      body.write_byte(1_u8)
      [0, 4, 1, 10, 4].each { |value| body.write_bytes(value.to_u16, IO::ByteFormat::LittleEndian) }
      io = IO::Memory.new
      io.write_bytes(body.size.to_u32, IO::ByteFormat::BigEndian)
      io.write(body.to_slice)
      io.write_bytes(Digest::CRC32.checksum(body.to_slice), IO::ByteFormat::BigEndian)
      SQL::Puffin.read(io.to_slice, 20_i64).map(&.[0]).should eq((10_i64..14_i64).to_a)
    end

    it "raises only Arrow::Error for damaged files" do
      random = Random.new(5)
      vectors = [SQL::Puffin.write((0_i64...9000_i64).to_a), SQL::Puffin.write([1_i64, 70_000_i64], [3_i64, 4_i64], "x")]
      vectors.each do |vector|
        damaged(vector, random) do |bytes|
          SQL::Puffin.read(bytes, 100_000_i64)
        rescue Arrow::Error
        end
      end
      text = String.new(vectors[1])
      changes = [
        { %("offset":4), %("offset":[]) },
        { %("blobs":[), %("blobs":5,"b":[) },
        { %("ducklake-snapshot-id":"3"), %("ducklake-snapshot-id":{}) },
      ]
      changes.each do |from, to|
        # Keep the length of the footer right
        length = IO::ByteFormat::LittleEndian.decode(Int32, vectors[1][-12, 4]) + to.bytesize - from.bytesize
        file = text.byte_slice(0, text.bytesize - 12).sub(from, to).to_slice + vectors[1][-12, 12]
        IO::ByteFormat::LittleEndian.encode(length, file[-12, 4])
        expect_raises(DuckLakeError) { SQL::Puffin.read(file, 100_000_i64) }
      end
    end
  end

  describe SQL::Footer do
    it "adds field ids and removes bounds" do
      with_checked_pool do |pool|
        rows = batch(pool, schema(a: DT.int64, b: DT.float64), [1_i64, 2_i64], [0.5, nil])
        io = IO::Memory.new
        fields = rows.schema.fields.zip([7_i64, 9_i64]).map { |field, id| SQL::Footer.with_field_id(field, id) }
        Arrow::Parquet::Writer.write_batches([rows], Arrow::Schema.new(fields), io, pool: pool)
        rows.release
        file = io.to_slice
        info = SQL::Footer.read(file)
        info.field_ids.should eq([7, 9])
        info.index(9_i64).should eq(1)
        bare = SQL::Footer.read(SQL::Footer.without_bounds(file, [1]))
        bare.metadata.row_groups[0].columns[1].statistics.try(&.min_value).should be_nil
        bare.metadata.row_groups[0].columns[1].statistics.try(&.null_count).should eq(1)
        bare.metadata.row_groups[0].columns[0].statistics.try(&.min_value).should_not be_nil
        random = Random.new(1)
        damaged(file, random) do |bytes|
          SQL::Footer.read(bytes)
          SQL::Footer.without_bounds(bytes, [0])
        rescue Arrow::Error
        end
      end
    end
  end

  describe SQL::Changes do
    it "parses what it and DuckDB write" do
      text = %(dropped_table:4,created_table:"main"."a "",b",inserted_into_table:1,deleted_from_table:2,inlined_insert:3)
      changes = SQL::Changes.new.parse(text)
      changes.to_s.should eq(text)
      changes.created("created_table").should eq([["main", %(a ",b)]])
      changes.includes?("inlined_insert", 3_i64).should be_true
      SQL::Changes.new.parse("flushed_inlined:5").includes?("inline_flush", 5_i64).should be_true
      expect_raises(Arrow::UnsupportedError) { SQL::Changes.new.parse("melted_table:5") }
      ["inserted_into_table", "inserted_into_table:x", %(created_table:"a), "dropped_table:1;"].each do |bad|
        expect_raises(DuckLakeError) { SQL::Changes.new.parse(bad) }
      end
    end
  end

  describe SQL::Text do
    it "formats and parses values as DuckDB does" do
      micros, zoned, nanos = DT.timestamp(TimeUnit::Microsecond), DT.timestamp(TimeUnit::Microsecond, "UTC"), DT.timestamp(TimeUnit::Nanosecond)
      {
        {"2024-02-29", DT.date32, 19_782},
        {"0001-01-01", DT.date32, -719_162},
        {"0001-01-01 (BC)", DT.date32, -719_528},
        {"infinity", DT.date32, Int32::MAX},
        {"2024-01-01 00:00:00", micros, 1_704_067_200_000_000},
        {"1969-12-31 23:59:59.5", micros, -500_000_i64},
        {"2024-01-01 00:00:00+00", zoned, 1_704_067_200_000_000},
        {"2024-01-01 00:00:00.000000001", nanos, 1_704_067_200_000_000_001},
        {"-0.05", DT.decimal128(5, 2), -5_i128},
        {"nan", DT.float64, nil},
        {"-inf", DT.float64, -Float64::INFINITY},
        {"true", DT.boolean, true},
        {"-128", DT.int8, -128_i8},
        {"18446744073709551615", DT.uint64, UInt64::MAX},
      }.each do |text, type, value|
        parsed = SQL::Text.parse(text, type)
        parsed.should eq(value) unless value.nil?
        SQL::Text.format(parsed, type).should eq(text)
      end
      SQL::Text.parse("2024-01-01 02:00:00+02", zoned).should eq(1_704_067_200_000_000)
      {"2024-02-30" => DT.date32, "300" => DT.int8, "1.005" => DT.decimal128(3, 2), "2024-01-01 25:00:00" => micros, "" => DT.int32, "\xff" => DT.float64}.each do |text, type|
        SQL::Text.parse?(text, type).should be_nil
        expect_raises(DuckLakeError) { SQL::Text.parse(text, type) }
      end
    end
  end

  describe SQL::Transform do
    it "gives the partition values of DuckDB" do
      date = SQL::Text.parse("1969-12-30", DT.date32)
      {"year" => 1969, "month" => 12, "day" => 30}.each { |transform, value| SQL::Transform.apply(transform, date, DT.date32).to_s.should eq(value.to_s) }
      time = SQL::Text.parse("1969-12-31 22:15:00", DT.timestamp(TimeUnit::Microsecond))
      SQL::Transform.apply("hour", time, DT.timestamp(TimeUnit::Microsecond)).to_s.should eq("22")
      # Values of the specification of Iceberg, which DuckLake follows
      SQL::Transform.murmur3(Bytes[34, 0, 0, 0, 0, 0, 0, 0]).to_i32!.should eq(2_017_239_379)
      SQL::Transform.murmur3("iceberg".to_slice).to_i32!.should eq(1_210_000_089)
    end
  end

  describe "Damaged catalogs" do
    it "raises only Arrow::Error for wrong values in the metadata tables" do
      with_directory do |dir|
        random = Random.new(3)
        values = ["NULL", "-1", "''", "'x'", "9223372036854775807", "x'00ff'", "1.5", "'../../x'"]
        original = ::File.read(restore("duckdb-1.1", dir)).to_slice
        60.times do |i|
          path = "#{dir}/#{i}.sqlite"
          ::File.write(path, original)
          DB.open("sqlite3://#{path}") do |db|
            table = SQL::Layout::TABLES.keys.sample(random)
            column = SQL::Layout::TABLES[table].sample(random)[0]
            db.exec("UPDATE OR IGNORE #{table} SET #{SQL.quote(column)} = #{values.sample(random)}")
          end
          with_checked_pool do |pool|
            lake = nil
            begin
              lake = Arrow::DuckLake.open_sqlite(path, data_path: "#{dir}/data/", override_data_path: true)
              lake.snapshots
              lake.list_views("main")
              lake.list_macros("main")
              events = lake.table("main", "events")
              events.statistics
              events.read_batches(pool: pool, predicates: [Pred.gt("id", 5_i64)]).each(&.release)
              events.changes(1_i64, pool: pool).each(&.release)
              events.delete(Pred.eq("id", 1_i64), pool: pool)
            rescue Arrow::Error
            ensure
              lake.try(&.close)
            end
          end
        end
      end
    end
  end
end
