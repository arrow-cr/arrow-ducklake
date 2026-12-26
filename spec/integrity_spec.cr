require "./spec_helper"

# In-memory store with hooks to interleave other writers and simulate lost responses.
private class HookedStore < ObjectStore::MemoryObjectStore
  property after_put : Proc(String, Nil)?
  property? lose_response = false

  def put(path : String, data : Bytes) : Nil
    super
    if hook = @after_put
      hook.call(path) if path.ends_with?(".parquet")
    end
  end

  def put_if_absent(path : String, data : Bytes) : Bool
    created = super
    return false if lose_response?
    created
  end
end

private ID_SCHEMA = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64, nullable: false)])

private def int_batch(pool, schema : Arrow::Schema, *columns : Array(Int64?)) : Arrow::RecordBatch
  arrays = columns.map { |c| Arrow::Int64Array.from_nullable(c, pool: pool).as(Arrow::ColumnArray) }.to_a
  Arrow::RecordBatch.new(schema, arrays)
end

private def append(catalog, pool, schema : Arrow::Schema, *columns : Array(Int64?)) : Int64
  batch = int_batch(pool, schema, *columns)
  begin
    catalog.append_batches("s", "t", [batch], pool)
  ensure
    batch.release
  end
end

private def nullable_schema(*names : String) : Arrow::Schema
  Arrow::Schema.new(names.map { |n| Arrow::Field.new(n, Arrow::DataType.int64, nullable: true) }.to_a)
end

private def read_ints(table, pool, column : String, predicates = [] of Arrow::Predicate) : Array(Int64?)
  batches = table.read_batches(pool: pool, predicates: predicates)
  begin
    batches.flat_map { |b| b[column].as(Arrow::Int64Array).to_a }
  ensure
    batches.each(&.release)
  end
end

private def new_catalog(store, schema : Arrow::Schema) : Arrow::DuckLake::Catalog
  catalog = Arrow::DuckLake::Catalog.open(store, "lake")
  catalog.create_schema("s")
  catalog.create_table("s", "t", schema)
  catalog
end

describe "DuckLake integrity" do
  describe "concurrent catalogs over one object store" do
    it "never loses commits of independent catalogs" do
      with_checked_pool do |pool|
        store = ObjectStore::MemoryObjectStore.new
        first = new_catalog(store, ID_SCHEMA)
        second = Arrow::DuckLake::Catalog.open(store, "lake")
        snapshots = [] of Int64
        5.times do |i|
          snapshots << append(first, pool, ID_SCHEMA, [i.to_i64 * 2] of Int64?)
          snapshots << append(second, pool, ID_SCHEMA, [i.to_i64 * 2 + 1] of Int64?)
        end
        snapshots.uniq.size.should eq(10)

        reopened = Arrow::DuckLake::Catalog.open(store, "lake")
        read_ints(reopened.table("s", "t"), pool, "id").should eq((0_i64..9_i64).to_a)
        reopened.active_data_files("s", "t").map(&.data_file_id).uniq.size.should eq(10)
        first.reload
        first.current_snapshot_id.should eq(reopened.current_snapshot_id)
      end
    end

    it "detects objects created by another catalog" do
      store = ObjectStore::MemoryObjectStore.new
      first = Arrow::DuckLake::Catalog.open(store, "lake")
      second = Arrow::DuckLake::Catalog.open(store, "lake")
      first.create_schema("s")
      expect_raises(Arrow::DuckLake::AlreadyExistsError) { second.create_schema("s") }
      second.create_table("s", "t", ID_SCHEMA)
      first.reload
      first.table_names("s").should eq(["t"])
    end

    it "rejects position deletes against data files another catalog removed" do
      with_checked_pool do |pool|
        store = ObjectStore::MemoryObjectStore.new
        first = new_catalog(store, ID_SCHEMA)
        append(first, pool, ID_SCHEMA, [1_i64, 2_i64] of Int64?)
        second = Arrow::DuckLake::Catalog.open(store, "lake")
        file = first.active_data_files("s", "t").first
        batch = int_batch(pool, ID_SCHEMA, [7_i64, 8_i64] of Int64?)
        begin
          first.overwrite_batches("s", "t", [batch], pool)
        ensure
          batch.release
        end
        expect_raises(Arrow::DuckLake::ConflictError) do
          second.write_delete_file("s", "t", file.data_file_id, [0_i64], pool)
        end
        expect_raises(Arrow::DuckLake::NotFoundError) do
          second.add_delete_file("s", "t", 999_i64, "x.parquet", 1_i64, 1_i64)
        end
        read_ints(Arrow::DuckLake::Catalog.open(store, "lake").table("s", "t"), pool, "id").should eq([7_i64, 8_i64])
      end
    end

    it "commits once when the store's response to a successful commit is lost" do
      with_checked_pool do |pool|
        store = HookedStore.new
        catalog = new_catalog(store, ID_SCHEMA)
        store.lose_response = true
        append(catalog, pool, ID_SCHEMA, [1_i64] of Int64?)
        store.lose_response = false
        read_ints(Arrow::DuckLake::Catalog.open(store, "lake").table("s", "t"), pool, "id").should eq([1_i64])
      end
    end

    it "fails an append whose table schema changed after the file was written" do
      with_checked_pool do |pool|
        store = HookedStore.new
        catalog = new_catalog(store, nullable_schema("a", "b"))
        other = Arrow::DuckLake::Catalog.open(store, "lake")
        store.after_put = ->(_path : String) do
          store.after_put = nil
          other.rename_column("s", "t", "a", "c")
          other.rename_column("s", "t", "b", "a")
          nil
        end
        expect_raises(Arrow::DuckLake::ConflictError) do
          append(catalog, pool, nullable_schema("a", "b"), [1_i64] of Int64?, [2_i64] of Int64?)
        end
      end
    end

    it "opens catalogs written as a single JSON document and takes them over" do
      with_checked_pool do |pool|
        store = ObjectStore::MemoryObjectStore.new
        state = Arrow::DuckLake::MetadataState.new
        state.schemas << Arrow::DuckLake::SchemaRecord.new(1_i64, "u", 0_i64, "s", "s/")
        state.snapshots.clear
        state.snapshots << Arrow::DuckLake::Snapshot.new(0_i64, 1_i64, 0_i64, 2_i64, 1_i64)
        store.put("lake/ducklake_metadata.json", state.to_json.to_slice)
        catalog = Arrow::DuckLake::Catalog.open(store, "lake")
        catalog.create_table("s", "t", ID_SCHEMA)
        stale = Arrow::DuckLake::Catalog.open(store, "lake")
        60.times { |i| append(catalog, pool, ID_SCHEMA, [i.to_i64] of Int64?) }
        append(stale, pool, ID_SCHEMA, [60_i64] of Int64?)
        read_ints(Arrow::DuckLake::Catalog.open(store, "lake").table("s", "t"), pool, "id").should eq((0_i64..60_i64).to_a)
      end
    end
  end

  describe "metadata validation" do
    it "raises a DuckLakeError for corrupt or incomplete metadata" do
      good = Arrow::DuckLake::MetadataState.new.to_json
      [
        "",
        "{",
        good[0, good.size - 5],
        good + "x",
        %({"snapshots":[]}),
        good.sub(/"snapshots":\[.*?\]/, %("snapshots":[])),
        good.sub(%("next_file_id":1), %("next_file":1)),
        good.sub(%("columns":[]), %("columns":[{"column_id":1,"begin_snapshot":0,"table_id":1,"column_order":99999999999,"column_name":"a","column_type":"BIGINT","nullable":true}])),
        good.sub(%("data_files":[]), %("data_files":[{"data_file_id":1,"table_id":1,"begin_snapshot":0,"file_order":0,"path":"p","file_format":"PARQUET","file_size_bytes":3,"row_id_start":0}])),
        good.sub(%("columns":[]), %("columns":[{"column_id":1,"begin_snapshot":0,"table_id":1,"column_order":0,"column_name":"a","column_type":"BIG\xffINT","nullable":true}])),
      ].each do |raw|
        store = ObjectStore::MemoryObjectStore.new
        store.put("lake/ducklake_metadata.json", raw.to_slice)
        expect_raises(Arrow::DuckLake::DuckLakeError) { Arrow::DuckLake::Catalog.open(store, "lake") }
      end
    end
  end

  describe "schema evolution by column id" do
    it "does not resurrect data of a dropped column re-added under the same name" do
      with_checked_pool do |pool|
        catalog = new_catalog(ObjectStore::MemoryObjectStore.new, nullable_schema("id", "v"))
        before = append(catalog, pool, nullable_schema("id", "v"), [1_i64] of Int64?, [10_i64] of Int64?)
        catalog.drop_column("s", "t", "v")
        catalog.add_column("s", "t", "v", Arrow::DataType.int64)
        append(catalog, pool, nullable_schema("id", "v"), [2_i64] of Int64?, [20_i64] of Int64?)
        table = catalog.table("s", "t")
        read_ints(table, pool, "v").should eq([nil, 20_i64])
        read_ints(table, pool, "id", [Arrow::Predicate.is_null("v")]).should contain(1_i64)
        read_ints(table.at_snapshot(before), pool, "v").should eq([10_i64])
      end
    end

    it "keeps renamed columns apart from new columns taking their old name" do
      with_checked_pool do |pool|
        catalog = new_catalog(ObjectStore::MemoryObjectStore.new, nullable_schema("a", "b"))
        append(catalog, pool, nullable_schema("a", "b"), [1_i64] of Int64?, [2_i64] of Int64?)
        catalog.rename_column("s", "t", "a", "x")
        catalog.rename_column("s", "t", "b", "a")
        catalog.add_column("s", "t", "b", Arrow::DataType.int64)
        table = catalog.table("s", "t")
        read_ints(table, pool, "x").should eq([1_i64])
        read_ints(table, pool, "a").should eq([2_i64])
        read_ints(table, pool, "b").should eq([nil])
        read_ints(table, pool, "x", [Arrow::Predicate.eq("a", 2_i64)]).should eq([1_i64])
        table.plan_scan(columns: ["b", "x"]).read_batches(pool: pool).each do |batch|
          batch.schema.fields.map(&.name).should eq(["b", "x"])
          batch.release
        end
      end
    end

    it "applies initial defaults to files written before the column existed" do
      with_checked_pool do |pool|
        catalog = new_catalog(ObjectStore::MemoryObjectStore.new, nullable_schema("id"))
        append(catalog, pool, nullable_schema("id"), [1_i64, 2_i64] of Int64?)
        catalog.add_column("s", "t", "v", Arrow::DataType.int64, initial_default: "42")
        append(catalog, pool, nullable_schema("id", "v"), [3_i64] of Int64?, [nil] of Int64?)
        table = catalog.table("s", "t")
        read_ints(table, pool, "v").should eq([42_i64, 42_i64, nil])
        read_ints(table, pool, "id", [Arrow::Predicate.eq("v", 42_i64)]).should contain(1_i64)
        catalog.rename_column("s", "t", "v", "w")
        read_ints(table, pool, "w").should eq([42_i64, 42_i64, nil])
        expect_raises(Arrow::SchemaError) do
          catalog.add_column("s", "t", "bad", Arrow::DataType.int64, initial_default: "abc")
        end
      end
    end
  end

  describe "writes" do
    it "rejects batches that do not match the table schema" do
      with_checked_pool do |pool|
        schema = Arrow::Schema.new([
          Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("v", Arrow::DataType.int64, nullable: true),
        ])
        catalog = new_catalog(ObjectStore::MemoryObjectStore.new, schema)
        expect_raises(Arrow::SchemaError) { append(catalog, pool, nullable_schema("id", "typo"), [1_i64] of Int64?, [2_i64] of Int64?) }
        expect_raises(Arrow::SchemaError) { append(catalog, pool, nullable_schema("v"), [1_i64] of Int64?) }
        expect_raises(Arrow::SchemaError) { append(catalog, pool, nullable_schema("id", "v"), [nil] of Int64?, [2_i64] of Int64?) }
        wrong = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int32, nullable: false)])
        batch = Arrow::RecordBatch.new(wrong, [Arrow::Int32Array.from_values([1], pool: pool)] of Arrow::ColumnArray)
        begin
          expect_raises(Arrow::SchemaError) { catalog.append_batches("s", "t", [batch], pool) }
        ensure
          batch.release
        end
        catalog.active_data_files("s", "t").should be_empty

        append(catalog, pool, ID_SCHEMA, [5_i64] of Int64?)
        read_ints(catalog.table("s", "t"), pool, "v").should eq([nil])
      end
    end

    it "writes no data file for an append without rows" do
      with_checked_pool do |pool|
        catalog = new_catalog(ObjectStore::MemoryObjectStore.new, ID_SCHEMA)
        before = catalog.current_snapshot_id
        append(catalog, pool, ID_SCHEMA, [] of Int64?).should eq(before + 1)
        catalog.append_batches("s", "t", [] of Arrow::RecordBatch, pool)
        catalog.active_data_files("s", "t").should be_empty
      end
    end

    it "keeps file order and row ids unique after files were removed" do
      with_checked_pool do |pool|
        catalog = new_catalog(ObjectStore::MemoryObjectStore.new, ID_SCHEMA)
        3.times { |i| append(catalog, pool, ID_SCHEMA, [i.to_i64] of Int64?) }
        catalog.delete_files("s", "t", [catalog.active_data_files("s", "t").first.data_file_id])
        append(catalog, pool, ID_SCHEMA, [3_i64] of Int64?)
        files = catalog.active_data_files("s", "t")
        files.map(&.file_order).uniq.size.should eq(3)
        files.map(&.row_id_start).uniq.size.should eq(3)
      end
    end
  end

  describe "reads" do
    it "fails instead of returning deleted rows when a delete file is missing" do
      with_checked_pool do |pool|
        store = ObjectStore::MemoryObjectStore.new
        catalog = new_catalog(store, ID_SCHEMA)
        append(catalog, pool, ID_SCHEMA, [1_i64, 2_i64] of Int64?)
        catalog.write_delete_file("s", "t", catalog.active_data_files("s", "t").first.data_file_id, [0_i64], pool)
        read_ints(catalog.table("s", "t"), pool, "id").should eq([2_i64])
        store.delete(catalog.active_delete_files("s", "t").first.path)
        expect_raises(Arrow::DuckLake::NotFoundError) { read_ints(catalog.table("s", "t"), pool, "id") }
      end
    end

    it "releases everything when a required column turns out to hold nulls" do
      with_checked_pool do |pool|
        store = ObjectStore::MemoryObjectStore.new
        catalog = new_catalog(store, nullable_schema("id", "v"))
        append(catalog, pool, nullable_schema("id", "v"), [nil, 2_i64] of Int64?, [1_i64, 2_i64] of Int64?)
        catalog.drop_column("s", "t", "v")
        catalog.add_column("s", "t", "v", Arrow::DataType.int64)
        path = store.list("lake/ducklake_metadata.v").max
        store.put(path, String.new(store.get(path)).gsub(%("nullable":true), %("nullable":false)).to_slice)
        expect_raises(Arrow::SchemaError) { read_ints(Arrow::DuckLake::Catalog.open(store, "lake").table("s", "t"), pool, "id") }
      end
    end

    it "removes delete files together with the data files they apply to" do
      with_checked_pool do |pool|
        catalog = new_catalog(ObjectStore::MemoryObjectStore.new, ID_SCHEMA)
        append(catalog, pool, ID_SCHEMA, [1_i64, 2_i64] of Int64?)
        id = catalog.active_data_files("s", "t").first.data_file_id
        catalog.write_delete_file("s", "t", id, [0_i64], pool)
        catalog.delete_files("s", "t", [id])
        catalog.active_delete_files("s", "t").should be_empty
      end
    end

    it "keeps files holding NaN when filtering by inequality" do
      with_checked_pool do |pool|
        schema = Arrow::Schema.new([Arrow::Field.new("f", Arrow::DataType.float64, nullable: true)])
        catalog = new_catalog(ObjectStore::MemoryObjectStore.new, schema)
        batch = Arrow::RecordBatch.new(schema, [Arrow::Float64Array.from_values([1.5, Float64::NAN], pool: pool)] of Arrow::ColumnArray)
        begin
          catalog.append_batches("s", "t", [batch], pool)
        ensure
          batch.release
        end
        plan = catalog.table("s", "t").plan_scan(predicates: [Arrow::Predicate.neq("f", 1.5)])
        plan.pruned_files.should eq(0)
      end
    end
  end
end
