require "./sql_helper"

include Arrow::DuckLake

# Fails the call number `fail_at`, and all that follow if `down`, as a full disk or a lost connection does.
private class FailingStore
  include ::ObjectStore

  getter calls = 0
  property fail_at = Int32::MAX
  property? down = false

  def initialize(@inner : ::ObjectStore, @error : Proc(Exception))
  end

  def arm(@fail_at : Int32, @down : Bool = false) : Nil
    @calls = 0
  end

  private def check : Nil
    number = @calls += 1
    raise @error.call if number == @fail_at || (down? && number > @fail_at)
  end

  {% for name, type in {delete: Nil, head_size: Int64, head: ::ObjectStore::ObjectMeta, open_read_io: IO} %}
    def {{ name.id }}(path : String) : {{ type }}
      check
      @inner.{{ name.id }}(path)
    end
  {% end %}

  def get(path : String) : Bytes
    check
    @inner.get(path)
  end

  def exists?(path : String) : Bool
    check
    @inner.exists?(path)
  end

  def get_range(path : String, offset : Int64, length : Int64) : Bytes
    check
    @inner.get_range(path, offset, length)
  end

  def put(path : String, data : Bytes) : Nil
    check
    @inner.put(path, data)
  end

  def put_if_absent(path : String, data : Bytes) : Bool
    check
    @inner.put_if_absent(path, data)
  end

  def list(prefix : String = "") : Array(String)
    check
    @inner.list(prefix)
  end
end

private ERRORS = {
  -> { ::File::Error.new("No space left on device", file: "x").as(Exception) },
  -> { ::ObjectStore::Error.new("HTTP 503").as(Exception) },
}

# Runs the block with the first call failing, then the second, until it succeeds.
private def each_failure(store : FailingStore, down : Bool, &) : Int32
  (1..500).each do |number|
    store.arm(number, down)
    begin
      yield
      return number if store.calls < number
    rescue ex : Arrow::Error
      ex.should be_a(DuckLakeError)
    ensure
      store.arm(Int32::MAX)
    end
  end
  raise "it never succeeds"
end

private def ids(table, pool) : Array(Int32)
  rows_of(table.read_batches(pool: pool, columns: ["id"])).map(&.[0].as(Int64 | Int32).to_i).sort!
end

describe StorageError do
  ERRORS.each_with_index do |error, kind|
    it "is what every operation of a SQL catalog raises when the store fails (#{kind})" do
      {false, true}.each do |encrypted|
        with_directory do |dir|
          with_checked_pool do |pool|
            store = FailingStore.new(::ObjectStore::LocalObjectStore.new, error)
            lake = Arrow::DuckLake.open_sqlite("#{dir}/lake.sqlite", data_path: "#{dir}/data/", store: store, data_inlining_row_limit: 0, encrypted: encrypted)
            lake.create_table("main", "t", schema(id: DT.int32, name: DT.utf8_view))
            # a new catalog has no caches
            open = -> { Arrow::DuckLake.open_sqlite("#{dir}/lake.sqlite", store: store) }
            table = lake.table("main", "t")
            expected = [] of Int32
            check = ->(count : Int32) do
              fresh = open.call
              ids(fresh.table("main", "t"), pool).should eq(expected)
              fresh.close
              count.should be > 1
            end

            2.times do |i|
              added = [i * 10, i * 10 + 1, i * 10 + 2]
              check.call(each_failure(store, false) do
                append(table, pool, added, added.map { |id| "v#{id}" })
                expected.concat(added)
              end)
            end
            expected.sort!
            check.call(each_failure(store, false) do
              fresh = open.call
              begin
                ids(fresh.table("main", "t"), pool).should eq(expected.sort)
              ensure
                fresh.close
              end
            end)
            check.call(each_failure(store, true) do
              table.delete(Pred.eq("id", expected[0].to_i64), pool: pool)
              expected.shift if store.calls < store.fail_at
            end)
            check.call(each_failure(store, false) { lake.rewrite_data_files(delete_threshold: 0.0, pool: pool) })
            check.call(each_failure(store, false) { lake.merge_adjacent_files(pool: pool) })
            lake.expire_snapshots(older_than: Time.utc + 1.day)
            check.call(each_failure(store, false) { lake.cleanup_old_files(older_than: Time.utc + 1.day) })
            check.call(each_failure(store, false) { lake.delete_orphaned_files(older_than: Time.utc + 1.day) })
            lake.close
          end
        end
      end
    end

    it "is what every operation of a JSON catalog raises when the store fails (#{kind})" do
      with_checked_pool do |pool|
        store = FailingStore.new(::ObjectStore::MemoryObjectStore.new, error)
        catalog = nil
        each_failure(store, false) { catalog = Arrow::DuckLake::Catalog.open(store, "lake") }
        catalog = catalog.not_nil!
        each_failure(store, true) { catalog.create_schema("s") unless catalog.schema?("s") }
        catalog.reload
        catalog.create_table("s", "t", schema(id: DT.int32, name: DT.utf8_view)) unless catalog.table?("s", "t")
        table = catalog.table("s", "t")
        fresh = -> { Arrow::DuckLake::Catalog.open(store, "lake").table("s", "t") }

        expected = [] of Int32
        2.times do |i|
          added = [i * 10, i * 10 + 1]
          each_failure(store, false) do
            append(table, pool, added, added.map { |id| "v#{id}" })
            expected.concat(added)
          end.should be > 1
        end
        expected.sort!
        ids(fresh.call, pool).should eq(expected)
        each_failure(store, false) { ids(fresh.call, pool).should eq(expected) }.should be > 1
        each_failure(store, false) do
          catalog.write_delete_file("s", "t", table.data_files[0].data_file_id, [0_i64], pool: pool)
        end.should be > 1
        expected.shift
        ids(fresh.call, pool).should eq(expected)
        each_failure(store, false) { catalog.expire_snapshots(catalog.current_snapshot_id, delete_orphan_files: true) }
        each_failure(store, false) { catalog.delete_orphaned_files(Time.utc + 1.day) }.should be > 1
        ids(fresh.call, pool).should eq(expected)
      end
    end
  end

  it "tells a commit that failed from one of which nothing is known" do
    inner = ::ObjectStore::MemoryObjectStore.new
    store = FailingStore.new(inner, ERRORS[1])
    catalog = Arrow::DuckLake::Catalog.open(store, "lake")
    store.arm(1)
    expect_raises(StorageError, "HTTP 503") { catalog.create_schema("a") }
    store.arm(1, true)
    expect_raises(CommitUnknownError) { catalog.create_schema("a") }
    store.arm(Int32::MAX)
    catalog.create_schema("a")
    Arrow::DuckLake::Catalog.open(inner, "lake").schema_names.should eq(["a"])
  end

  it "is raised when the catalog database cannot be opened" do
    with_directory do |dir|
      ::File.write("#{dir}/file", "x")
      expect_raises(StorageError) { Arrow::DuckLake.open_sqlite("#{dir}/file/lake.sqlite", data_path: "#{dir}/data/") }
    end
  end
end
