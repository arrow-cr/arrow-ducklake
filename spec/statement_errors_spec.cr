require "./sql_helper"

# Fails a statement of the catalog database, before or after it took effect.
module StatementFault
  class_property at = Int32::MAX
  class_property? after = false
  class_property count = 0

  def self.arm(@@at : Int32, @@after : Bool) : Nil
    @@count = 0
  end

  def self.point(& : -> T) : T forall T
    number = @@count += 1
    return yield unless number == @@at
    yield if after?
    raise SQLite3::Exception.new("disk I/O error", 10)
  end
end

class SQLite3::Exception
  def initialize(@message : String, code : Int32)
    @code = LibSQLite3::Code.new(code)
  end
end

class SQLite3::Statement
  protected def perform_query(args : Enumerable) : DB::ResultSet
    StatementFault.point { previous_def }
  end

  protected def perform_exec(args : Enumerable) : DB::ExecResult
    StatementFault.point { previous_def }
  end
end

module Arrow::DuckLake
  describe "Errors of the catalog database" do
    contents = ->(lake : Lake, pool : MemoryPool) do
      lake.list_tables("main").map { |info| {info.name, rows(lake.table("main", info.name), pool)} }
    end

    operations = {
      "append"      => ->(lake : Lake, pool : MemoryPool) { append(lake.table("main", "t"), pool, (10_i64...15_i64).to_a); nil },
      "append rows" => ->(lake : Lake, pool : MemoryPool) { append(lake.table("main", "t"), pool, [10_i64]); nil },
      "delete"      => ->(lake : Lake, pool : MemoryPool) { lake.table("main", "t").delete(Pred.lt("id", 3_i64), pool: pool); nil },
      "create"      => ->(lake : Lake, _pool : MemoryPool) { lake.create_table("main", "u", schema(id: DT.int64)); nil },
      "merge"       => ->(lake : Lake, pool : MemoryPool) { lake.merge_adjacent_files(pool: pool); nil },
      "read"        => ->(lake : Lake, pool : MemoryPool) { contents.call(lake, pool); nil },
    }
    operations.each do |name, operation|
      it "leave all or nothing of an operation, and say so: #{name}" do
        with_directory do |dir|
          with_checked_pool do |pool|
            lake = DuckLake.open_sqlite("#{dir}/lake.sqlite", data_path: "#{dir}/data/", data_inlining_row_limit: 2)
            lake.create_table("main", "t", schema(id: DT.int64))
            {[0_i64, 1_i64, 2_i64], [3_i64, 4_i64, 5_i64]}.each { |ids| append(lake.table("main", "t"), pool, ids) }
            before = contents.call(lake, pool)
            files = Dir.glob("#{dir}/data/**/*.parquet").to_set
            lake.close
            {false, true}.each do |after|
              expected, finished, unknown = nil, false, 0
              (1..200).each do |number|
                ::File.copy("#{dir}/lake.sqlite", "#{dir}/copy.sqlite")
                lake = DuckLake.open_sqlite("#{dir}/copy.sqlite", data_inlining_row_limit: 2)
                error = nil
                StatementFault.arm(number, after)
                begin
                  operation.call(lake, pool)
                rescue ex : DuckLakeError
                  error = ex
                ensure
                  finished = StatementFault.count < number
                  StatementFault.arm(Int32::MAX, false)
                end
                pool.used_bytes.should eq(0)
                happened = !error.nil? && lake.current_snapshot_id > 3
                case error
                when nil                then expected = contents.call(lake, pool)
                when CommitUnknownError then unknown += 1
                else
                  happened.should be_false
                  (Dir.glob("#{dir}/data/**/*.parquet").to_set - files).should be_empty
                end
                contents.call(lake, pool).should eq(before) if error && !happened
                # The same catalog works afterwards.
                operation.call(lake, pool) if error && !happened
                done = contents.call(lake, pool)
                (expected ||= done).should eq(done)
                lake.close
                Dir.glob("#{dir}/data/**/*.parquet") { |path| ::File.delete(path) unless files.includes?(path) }
                break if finished
              end
              finished.should be_true
              unknown.should eq(name == "read" ? 0 : 1)
            end
          end
        end
      end
    end

    it "leave all or nothing of a migration" do
      with_directory do |dir|
        with_checked_pool do |pool|
          json = Catalog.open(ObjectStore::LocalObjectStore.new(dir), "lake")
          json.create_schema("s")
          json.create_table("s", "t", schema(id: DT.int64))
          rows = batch(pool, schema(id: DT.int64), [1_i64, 2_i64])
          json.append_batches("s", "t", [rows], pool: pool)
          rows.release
          finished, number, unknown = false, 0, 0
          until finished
            path = "#{dir}/#{number += 1}.sqlite"
            StatementFault.arm(number, false)
            lake = begin
              DuckLake.migrate_to_sqlite(json, path, pool: pool)
            rescue CommitUnknownError
              unknown += 1
              nil
            rescue DuckLakeError
              nil
            ensure
              finished = StatementFault.count < number
              StatementFault.arm(Int32::MAX, false)
            end
            # It says that there is a catalog already if a failed one left something.
            lake ||= DuckLake.migrate_to_sqlite(json, path, pool: pool)
            lake.schema_names.sort.should eq(["main", "s"])
            rows(lake.table("s", "t"), pool).should eq([[1_i64], [2_i64]])
            lake.close
          end
          unknown.should eq(1)
        end
      end
    end
  end
end
