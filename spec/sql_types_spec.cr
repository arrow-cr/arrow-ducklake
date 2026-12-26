require "./sql_helper"
require "uuid"

private alias CT = Arrow::DuckLake::SQL::ColumnTypes
private alias Datums = Arrow::DuckLake::SQL::Datums
private alias Interval = Arrow::IntervalMonthDayNano

private def int(value : Int) : Scalar
  Arrow::Int256.new(value)
end

private def field(name : String, type : String) : Arrow::Field
  Arrow::Field.new(name, CT.to_arrow(type), metadata: CT.metadata(type))
end

private def list_of(field : Arrow::Field) : DT
  DT.list(field.with_name("element"))
end

private def list_of(type : DT) : DT
  list_of(Arrow::Field.new("element", type))
end

private def struct_of(*fields : Arrow::Field) : DT
  DT.struct_type(fields.to_a)
end

private def fields_of(**columns) : DT
  DT.struct_type(columns.map { |name, type| Arrow::Field.new(name.to_s, type) }.to_a)
end

private def map_of(key : DT, value : DT) : DT
  DT.map(Arrow::Field.new("key", key, nullable: false), Arrow::Field.new("value", value))
end

# Three values of each type in ascending order, with their text in the catalog.
private VALUES = {
  "int128"   => { {int(Int128::MIN), "-170141183460469231731687303715884105728"}, {int(0), "0"}, {int(Int128::MAX), "170141183460469231731687303715884105727"} },
  "uint128"  => { {int(0), "0"}, {int(7), "7"}, {int(UInt128::MAX), "340282366920938463463374607431768211455"} },
  "time"     => { {0_i64, "00:00:00"}, {3_723_500_000_i64, "01:02:03.5"}, {86_400_000_000_i64, "24:00:00"} },
  "time_ns"  => { {0_i64, "00:00:00"}, {1_i64, "00:00:00.000000001"}, {86_399_999_999_999_i64, "23:59:59.999999999"} },
  "timetz"   => { {0_i64, "00:00:00+00"}, {3_723_500_000_i64, "01:02:03.5+00"}, {86_399_000_000_i64, "23:59:59+00"} },
  "uuid"     => { {Bytes.new(16), "00000000-0000-0000-0000-000000000000"}, {UUID.new("00112233-4455-6677-8899-aabbccddeeff").bytes.to_slice.dup, "00112233-4455-6677-8899-aabbccddeeff"}, {Bytes.new(16, 255), "ffffffff-ffff-ffff-ffff-ffffffffffff"} },
  "json"     => { {"1", "1"}, {"[1, 2]", "[1, 2]"}, {"{\"a\": null}", "{\"a\": null}"} },
  "interval" => { {Interval.new(0, 0, 0), nil}, {Interval.new(0, 3, 14_706_789_000_000), nil}, {Interval.new(14, 0, 0), nil} },
}

module Arrow::DuckLake
  describe "Column types of the SQL catalog" do
    VALUES.each do |type, values|
      it "keeps #{type} columns and their bounds" do
        with_lake(inline: 3) do |lake, pool, _|
          column = field("v", type)
          table = lake.create_table("main", "t", Schema.new([Field.new("i", DT.int32), column, Field.new("l", list_of(column)), Field.new("s", struct_of(column.with_name("a")))]))
          table.columns[1].type.should eq(type)
          table.schema[1].should eq(column)
          first, second, third = values.map(&.[0].as(Scalar))
          # in a file, and then in the catalog database
          append(table, pool, [1, 2, 3, 4], [second, first, nil, first], [Datums.of(first, nil), Datums.new([] of Scalar), nil, Datums.of(second)], [Datums.of(first), Datums.of(nil), nil, Datums.of(second)])
          append(table, pool, [5, 6], [third, nil], [Datums.of(third), nil], [Datums.of(third), nil])
          # DuckDB cannot read lists of JSON from the catalog database
          table.data_files.size.should eq(type == "json" ? 2 : 1)
          expected = [
            [1, second, Datums.of(first, nil), Datums.of(first)], [2, first, Datums.new([] of Scalar), Datums.of(nil)], [3, nil, nil, nil],
            [4, first, Datums.of(second), Datums.of(second)], [5, third, Datums.of(third), Datums.of(third)], [6, nil, nil, nil],
          ]
          rows(table, pool).should eq(expected)
          stats = table.statistics.column_statistics
          low, high = values[0][1], values[2][1]
          {"v" => 2, "l.element" => 4, "s.a" => 3}.each do |name, nulls|
            {name, stats[name].min_value, stats[name].max_value, stats[name].null_count}.should eq({name, low, high, nulls})
          end
          unless type == "interval"
            table.plan_scan(predicates: [Pred.eq("s.a", Arrow::DuckLake::SQL.predicate_value(second))]).files.size.should eq(1)
            table.plan_scan(predicates: [Pred.gt("s.a", Arrow::DuckLake::SQL.predicate_value(second))]).files.size.should eq(0) unless type == "json" || type.ends_with?("int128")
          end
          lake.flush_inlined_data(pool: pool)
          lake.merge_adjacent_files(pool: pool)
          table.data_files.size.should eq(1)
          rows(table, pool).should eq(expected)
          table.at_snapshot(2).row_count.should eq(4)
        end
      end
    end

    it "keeps nested values of any depth" do
      with_lake(inline: 2) do |lake, pool, _|
        inner = fields_of(name: DT.utf8_view, tags: list_of(DT.utf8_view))
        table = lake.create_table("main", "t", schema(i: DT.int32, deep: list_of(fields_of(m: map_of(DT.utf8_view, inner), n: DT.null))))
        texts = ["", " a ", "NULL", "null", "it's", "a\\b", "{x: [1, 2], y=\"z\"}", "é\n", "'"]
        value = Datums.of(
          Datums.of(Datums.new(texts.map { |text| Datums.of(text, Datums.of(text, Datums.new(texts.map(&.as(Scalar))))).as(Scalar) }), nil), nil,
          Datums.of(Datums.new([] of Scalar), nil), Datums.of(nil, nil), Datums.of(Datums.of(Datums.of("k", nil), Datums.of("l", Datums.of(nil, nil))), nil),
        )
        append(table, pool, [1, 2], [value, nil])
        append(table, pool, [3, 4, 5], [value, nil, Datums.new([] of Scalar)])
        table.files.inlined.sum(&.rows.size).should eq(2)
        rows(table, pool).map(&.[1]).should eq([value, nil, value, nil, Datums.new([] of Scalar)])
        table.columns.flat_map(&.tree).map { |column| {column.column_id, column.name, column.type, column.parent_column} }.should eq([
          {1, "i", "int32", nil}, {2, "deep", "list", nil}, {3, "element", "struct", 2}, {4, "m", "map", 3}, {5, "key", "varchar", 4}, {6, "value", "struct", 4},
          {7, "name", "varchar", 6}, {8, "tags", "list", 6}, {9, "element", "varchar", 8}, {10, "n", "null", 3},
        ])
        table.delete(Pred.eq("i", 1), pool: pool)
        table.update({"deep" => [{"m" => {"k" => {"name" => "new"}}}]}, where: Pred.eq("i", 4), pool: pool).updated.should eq(1)
        table.upsert([source = batch(pool, table.schema, [5, 6], [value, nil])], on: ["i"], pool: pool).updated.should eq(1)
        source.release
        changed = Datums.of(Datums.of(Datums.of(Datums.of("k", Datums.of("new", nil))), nil))
        rows(table, pool).should eq([[2, nil], [3, value], [4, changed], [5, value], [6, nil]])
        rows_of(table.changes(table.catalog.current_snapshot_id, pool: pool)).map { |row| {row[2], row[3], row[4]} }.sort_by!(&.to_s).should eq([
          {"insert", 6, nil}, {"update_postimage", 5, value}, {"update_preimage", 5, Datums.new([] of Scalar)},
        ].sort_by!(&.to_s))
      end
    end

    it "keeps Variants" do
      with_lake(inline: 2) do |lake, pool, _|
        documents = ["{\"a\":1,\"b\":[true,null]}", nil, "\"text\"", "3"]
        table = lake.create_table("main", "t", Schema.new([Field.new("i", DT.int32), field("v", "variant")]))
        write = ->(ids : Array(Int32), values : Array(String?)) do
          variants = Variant::VariantColumn.from_json(values, pool)
          rows = RecordBatch.new(Schema.new([Field.new("i", DT.int32), variants.field("v")]), [Int32Array.from_values(ids, pool: pool), variants.storage] of ColumnArray, ids.size)
          table.append([rows], pool: pool)
          rows.release
        end
        write.call([1, 2, 3, 4], documents)
        write.call([5, 6], documents.first(2))
        table.data_files.size.should eq(1)
        read = -> do
          table.read_batches(pool: pool).flat_map do |rows|
            variants = Variant::VariantColumn.new(rows["v"].retain.as(StructArray))
            result = (0...rows.row_count).map { |i| {rows[0].as(Int32Array)[i], variants[i].try(&.to_json)} }
            variants.release
            rows.release
            result
          end.sort_by! { |id, _| id.not_nil! }
        end
        expected = (documents + documents.first(2)).map_with_index { |document, i| {i + 1, document} }
        read.call.should eq(expected)
        lake.flush_inlined_data(pool: pool)
        lake.merge_adjacent_files(pool: pool)
        read.call.should eq(expected)
        matching(table, pool, Pred.is_null("v")).size.should eq(2)
      end
    end

    it "keeps geometry in files, with its extent" do
      point = ->(x : Float64, y : Float64) do
        io = IO::Memory.new
        io.write_byte(1)
        io.write_bytes(1_u32, IO::ByteFormat::LittleEndian)
        {x, y}.each { |value| io.write_bytes(value, IO::ByteFormat::LittleEndian) }
        io.to_slice.as(Scalar)
      end
      with_lake(inline: 10) do |lake, pool, _|
        table = lake.create_table("main", "t", Schema.new([Field.new("i", DT.int32), field("g", "geometry")]))
        append(table, pool, [1, 2, 3], [point.call(1.0, 2.0), nil, point.call(-3.0, 5.5)])
        append(table, pool, [4], [point.call(9.0, 0.0)])
        table.files.inlined.sum(&.rows.size).should eq(0)
        table.data_files.size.should eq(2)
        rows(table, pool).map(&.[1]).should eq([point.call(1.0, 2.0), nil, point.call(-3.0, 5.5), point.call(9.0, 0.0)])
        query(lake, "SELECT extra_stats FROM ducklake_table_column_stats WHERE column_id = 2").should eq([
          [%({"bbox":{"xmin":-3.0,"xmax":9.0,"ymin":0.0,"ymax":5.5,"zmin":null,"zmax":null,"mmin":null,"mmax":null},"types":["point"]})],
        ])
        rows = batch(pool, table.schema, [5], [Bytes[1, 2, 3]])
        expect_raises(Arrow::Error, "Invalid geometry") { table.append([rows], pool: pool) }
        rows.release
        table.row_count.should eq(4)
      end
    end

    it "refuses values that a type cannot hold" do
      with_lake do |lake, pool, _|
        columns = %w(int128 uint128 time interval).map { |type| field(type, type) }
        table = lake.create_table("main", "t", Schema.new([Field.new("i", DT.int32)] + columns))
        {
          "int128" => int(Int128::MAX) + int(1), "uint128" => int(-1), "time" => 86_400_000_001_i64,
          "interval" => Interval.new(-1, 0, 0),
        }.each do |name, value|
          rows = batch(pool, Schema.new([Field.new("i", DT.int32), field(name, name)]), [1], [value])
          expect_raises(Arrow::Error, "is not a value of type #{name}") { table.append([rows], pool: pool) }
          rows.release
        end
        rows = batch(pool, Schema.new([Field.new("i", DT.int32), field("interval", "interval")]), [1], [Interval.new(0, 0, 1_500_000)])
        expect_raises(Arrow::Error, "whole milliseconds") { table.append([rows], pool: pool) }
        rows.release
        table.row_count.should eq(0)
        lake.schema_names.should eq(["main"])
      end
    end

    it "changes the fields of structs without rewriting files" do
      with_lake(inline: 1) do |lake, pool, _|
        customer = fields_of(name: DT.utf8_view, age: DT.int32)
        columns = schema(i: DT.int32, c: customer, l: list_of(fields_of(x: DT.int32)), m: map_of(DT.utf8_view, fields_of(y: DT.int32)))
        table = lake.create_table("main", "t", columns)
        first = [1, Datums.of("Ann", 30), Datums.of(Datums.of(1), nil), Datums.of(Datums.of("k", Datums.of(1)))] of Scalar
        append(table, pool, [1, 2], [first[1], nil], [first[2], nil], [first[3], nil])
        append(table, pool, [3], [first[1]], [first[2]], [first[3]])
        lake.add_field("main", "t", "c", Field.new("vip", DT.boolean), default: true)
        lake.add_field("main", "t", "c", Field.new("address", fields_of(city: DT.utf8_view)))
        lake.add_field("main", "t", "c.address", Field.new("zip", DT.int32), default: 7)
        lake.table("main", "t").add_field("l.element", Field.new("z", DT.utf8_view))
        lake.add_field("main", "t", "m.value", Field.new("z", DT.int64), default: 9)
        lake.rename_column("main", "t", "c.name", "full_name")
        lake.change_column_type("main", "t", "c.age", DT.int64)
        lake.drop_column("main", "t", "m.value.y")
        old = [Datums.of("Ann", 30_i64, true, nil), Datums.of(Datums.of(1, nil), nil), Datums.of(Datums.of("k", Datums.of(9_i64)))] of Scalar
        rows(table, pool).should eq([[1] + old, [2, nil, nil, nil], [3] + old])
        fresh = [Datums.of(nil, 1_i64, false, Datums.of("Rome", nil)), Datums.of(Datums.of(2, "z")), nil] of Scalar
        append(table, pool, [4, 5], [fresh[0], nil], [fresh[1], nil], [fresh[2], nil])
        rows(table, pool)[3].should eq([4] + fresh)
        matching(table, pool, Pred.eq("c.full_name", "Ann")).size.should eq(2)
        matching(table, pool, Pred.eq("c.age", 1_i64)).size.should eq(1)
        matching(table, pool, Pred.eq("c.address.city", "Rome")).size.should eq(1)
        table.plan_scan(predicates: [Pred.eq("c.address.city", "Oslo"), Pred.eq("c.age", 31_i64)]).files.should be_empty
        lake.flush_inlined_data(pool: pool)
        lake.merge_adjacent_files(pool: pool)
        rows(table, pool).should eq([[1] + old, [2, nil, nil, nil], [3] + old, [4] + fresh, [5, nil, nil, nil]])
        rows(table.at_snapshot(3), pool).should eq([first, [2, nil, nil, nil], [3] + first[1..]])
        # a struct can get all of its new fields at once
        lake.change_column_type("main", "t", "c", fields_of(age: DT.int64, address: fields_of(zip: DT.int64), email: DT.utf8_view))
        rows(table, pool)[3][1].should eq(Datums.of(1_i64, Datums.of(nil), nil))
        expect_raises(Arrow::SchemaError, "only structs have fields") { lake.add_field("main", "t", "l", Field.new("z", DT.int32)) }
        expect_raises(AlreadyExistsError) { lake.add_field("main", "t", "c", Field.new("AGE", DT.int32)) }
        expect_raises(Arrow::SchemaError, "from int64 to int32") { lake.change_column_type("main", "t", "c.age", DT.int32) }
        expect_raises(Arrow::SchemaError, "it is not a field of a struct") { lake.drop_column("main", "t", "l.element") }
        expect_raises(DuckLakeError, "the only field") { lake.drop_column("main", "t", "c.address.zip") }
      end
    end

    it "divides rows by keys of the new types" do
      with_lake do |lake, pool, _|
        ids = (0...8).map { |i| Bytes.new(16, i.to_u8).as(Scalar) }
        table = lake.create_table("main", "t", Schema.new([Field.new("i", DT.int32), field("id", "uuid"), field("n", "int128"), field("at", "time")]), partition_by: ["bucket(3, id)", "n", "hour(at)"])
        append(table, pool, (0...8).to_a, ids, (0...8).map { |i| int(i % 2) }, (0...8).map { |i| 3_600_000_000_i64 * (i // 4) })
        rows(table, pool).map(&.[1]).should eq(ids)
        kept = table.plan_scan(predicates: [Pred.eq("id", "03030303-0303-0303-0303-030303030303")]).files.size
        kept.should be < table.data_files.size
        matching(table, pool, Pred.eq("id", "03030303-0303-0303-0303-030303030303")).map(&.[0]).should eq([3])
        expect_raises(Arrow::Error, "variant") do
          lake.create_table("main", "v", Schema.new([field("v", "variant")]), partition_by: ["v"])
        end
      end
    end

    it "takes over files with nested columns" do
      with_lake do |lake, pool, dir|
        point = fields_of(x: DT.int32, y: DT.utf8_view)
        table = lake.create_table("main", "t", schema(i: DT.int32, p: point, l: list_of(point), m: map_of(DT.utf8_view, DT.int32)))
        narrow = fields_of(y: DT.utf8_view, x: DT.int16)
        rows = batch(pool, schema(m: map_of(DT.utf8_view, DT.int32), l: list_of(narrow), i: DT.int32, p: narrow),
          [Datums.of(Datums.of("k", 1)), nil], [Datums.of(Datums.of("a", 1_i16), nil), Datums.new([] of Scalar)], [1, 2], [Datums.of("b", 2_i16), nil])
        Dir.mkdir_p("#{dir}/data")
        ::File.open("#{dir}/data/other.parquet", "w") { |io| Arrow::Parquet::Writer.write_batches([rows], rows.schema, io) }
        rows.release
        table.add_files(["#{dir}/data/other.parquet"], pool: pool)
        rows(table, pool).should eq([[1, Datums.of(2, "b"), Datums.of(Datums.of(1, "a"), nil), Datums.of(Datums.of("k", 1))], [2, nil, Datums.new([] of Scalar), nil]])
        lake.rename_column("main", "t", "p.x", "z")
        rows(table, pool)[0][1].should eq(Datums.of(2, "b"))
        table.statistics.column_statistics["p.z"].max_value.should eq("2")
        table.plan_scan(predicates: [Pred.gt("p.z", 2)]).files.should be_empty
      end
    end

    describe "in lakes made by DuckDB" do
      it "reads every snapshot, and keeps them through changes" do
        with_directory do |dir|
          with_checked_pool do |pool|
            lake = Arrow::DuckLake.open_sqlite(restore("duckdb-types", dir), data_path: "#{dir}/data/", override_data_path: true)
            expect_same(lake, "duckdb-types", pool)
            nested = lake.table("main", "nested")
            matching(nested, pool, Pred.eq("s.c.y", 5)).map(&.[0]).should eq([5])
            matching(nested, pool, Pred.eq("s.z", 7)).map(&.[0]).should eq([1, 3, 4])
            nested.update({"i" => 60}, where: Pred.eq("i", 6), pool: pool).updated.should eq(1)
            lake.table("main", "flat").delete(Pred.eq("id", "00112233-4455-6677-8899-aabbccddeeff"), pool: pool).deleted.should eq(2)
            lake.flush_inlined_data(pool: pool)
            lake.merge_adjacent_files(pool: pool)
            lake.rewrite_data_files(delete_threshold: 0.0, pool: pool)
            expect_same(lake, "duckdb-types", pool)
            lake.close
          end
        end
      end

      it "reads shredded Variants and geometry" do
        with_directory do |dir|
          with_checked_pool do |pool|
            lake = Arrow::DuckLake.open_sqlite(restore("duckdb-types", dir), data_path: "#{dir}/data/", override_data_path: true)
            {"other" => ["{\"a\":1,\"b\":\"x\"}", "{\"a\":2,\"b\":\"y\"}", nil], "single" => ["[1,2]", "\"text\""]}.each do |name, expected|
              table = lake.table("main", name)
              table.columns[1].type.should eq("variant")
              table.read_batches(pool: pool).flat_map do |rows|
                variants = Variant::VariantColumn.new(rows[1].retain.as(StructArray))
                found = (0...rows.row_count).map { |i| variants[i].try(&.to_json) }
                variants.release
                rows.release
                found
              end.should eq(expected)
            end
            shapes = rows(lake.table("main", "other"), pool, ["i", "g"]).map(&.[1])
            shapes.map(&.as?(Bytes).try(&.size)).should eq([21, 41, nil])
            lake.close
          end
        end
      end

      it "tells deletes apart that a deletion vector file has for several snapshots" do
        with_directory do |dir|
          with_checked_pool do |pool|
            lake = Arrow::DuckLake.open_sqlite(restore("duckdb-types", dir), data_path: "#{dir}/data/", override_data_path: true)
            table = lake.table("main", "flushed")
            deletes = table.delete_files
            deletes.map { |file| {file.format, file.partial_max} }.should eq([{"puffin", nil}])
            snapshots = table.snapshot_history.select(&.operation.== "delete").map(&.id)
            snapshots.map { |id| table.at_snapshot(id).row_count }.should eq([7, 5, 3])
            snapshots.map { |id| rows_of(table.changes(id, id, pool: pool)).map { |row| {row[2], row[3]} }.sort_by!(&.to_s) }.should eq([
              [{"delete", 1}, {"delete", 5}, {"delete", 9}], [{"delete", 2}, {"delete", 6}], [{"delete", 3}, {"delete", 7}],
            ])
            lake.close
          end
        end
      end
    end

    it "reports nested text that is not a value" do
      column = SQL::Definer.column(Field.new("c", fields_of(a: list_of(DT.int32), b: DT.utf8_view)))
      SQL::Text.parse("{'a': [1, NULL], 'b': 'x'}", column).should eq(Datums.of(Datums.of(1, nil), "x"))
      SQL::Text.parse(" { b : x y , 'a':[ ] } ", column).should eq(Datums.of(Datums.new([] of Scalar), "x y"))
      ["", "{", "{'a': [1}", "{'a': [x]}", "{'z': 1}", "{'a': 1}", "{'b': 'x'} y", "{'b': 'x", "{'b'}", "[1]", "{'b': 'x\\"].each do |text|
        SQL::Text.parse?(text, column).should be_nil
        expect_raises(DuckLakeError, "Corrupt DuckLake catalog") { SQL::Text.parse(text, column) }
      end
    end

    it "releases a shredded Variant with a layout that does not exist" do
      with_checked_pool do |pool|
        # Variants have no unsigned numbers
        parts = [BinaryViewArray.from_values([Bytes[1, 0, 0]], pool: pool), UInt32Array.from_values([1_u32], pool: pool)] of ColumnArray
        array = StructArray.new(["metadata", "typed_value"], parts, 1)
        expect_raises(Arrow::Error) { SQL::Reshape.unshredded(array, SQL::Definer.column(field("v", "variant")).arrow_type, pool).release }
        array.release
      end
    end

    it "takes damaged Variants and geometry statistics for what they are" do
      # an object with widths of four bytes, whose count is close to the largest number
      SQL::VariantBytes.split?("c1ffffff7fff".hexbytes).should be_nil
      SQL::VariantBytes.split?("c1feffffff000000".hexbytes).should be_nil
      stats = SQL::GeometryStats.new.to_s
      SQL::GeometryStats.merge(stats, stats).should eq(stats)
      {"1", "[]", %({"bbox":1,"types":[]}), %({"bbox":{},"types":1}), "{"}.each { |text| SQL::GeometryStats.merge(stats, text).should be_nil }
    end
  end
end
