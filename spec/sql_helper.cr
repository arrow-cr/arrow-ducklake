require "./spec_helper"
require "../src/arrow-ducklake/sqlite"
require "file_utils"

alias Lake = Arrow::DuckLake::SQL::Catalog
alias DT = Arrow::DataType
alias Pred = Arrow::Predicate
alias Scalar = Arrow::DuckLake::SQL::Scalar

FIXTURES = "#{__DIR__}/fixtures"

# Yields an empty directory.
def with_lake(inline : Int32? = 0, &)
  with_directory do |dir|
    with_checked_pool do |pool|
      lake = Arrow::DuckLake.open_sqlite("#{dir}/lake.sqlite", data_path: "#{dir}/data/", data_inlining_row_limit: inline)
      begin
        yield lake, pool, dir
        integrity("#{dir}/lake.sqlite").should eq("ok")
      ensure
        lake.close
      end
    end
  end
end

def integrity(path : String) : String
  DB.open("sqlite3://#{path}", &.scalar("PRAGMA integrity_check").as(String))
end

def query(lake : Lake, sql : String) : Array(Array(Arrow::DuckLake::SQL::Value))
  lake.backend.read(&.query(sql))
end

def schema(**columns) : Arrow::Schema
  Arrow::Schema.new(columns.map { |name, type| Arrow::Field.new(name.to_s, type) }.to_a)
end

# Builds a batch from the values of each column.
def batch(pool : Arrow::MemoryPool, schema : Arrow::Schema, *columns) : Arrow::RecordBatch
  arrays = columns.map_with_index do |values, i|
    Arrow::DuckLake::SQL::ScalarBuilder.build(schema[i].data_type, values.map(&.as(Scalar)).to_a, pool).as(Arrow::ColumnArray)
  end
  Arrow::RecordBatch.new(schema, arrays.to_a)
end

# Appends rows given by column.
def append(table, pool : Arrow::MemoryPool, *columns) : Int64
  rows = batch(pool, table.schema, *columns)
  begin
    table.append([rows], pool: pool)
  ensure
    rows.release
  end
end

# Returns the rows of `batches` and releases them.
def rows_of(batches : Array(Arrow::RecordBatch)) : Array(Array(Scalar))
  batches.flat_map do |batch|
    rows = (0...batch.row_count).map do |i|
      index = (selection = batch.selection) ? selection[i].to_i : i
      batch.columns.map { |column| Arrow::DuckLake::SQL::Scalars.get(column, index) }
    end
    batch.release
    rows
  end
end

# Returns all rows of a table, sorted by the first column.
def rows(table, pool : Arrow::MemoryPool, columns : Array(String)? = nil) : Array(Array(Scalar))
  rows_of(table.read_batches(pool: pool, columns: columns)).sort_by! { |row| row[0].as(Int64 | Int32).to_i64 }
end

# Returns the rows of a table that fulfil a predicate, which must be the same ones with and without pruning.
def matching(table, pool : Arrow::MemoryPool, predicate : Arrow::Predicate) : Array(Array(Scalar))
  filter = Arrow::DuckLake::SQL::RowFilter.new(predicate, table.schema)
  found = [[predicate], [] of Arrow::Predicate].map do |predicates|
    batches = table.read_batches(pool: pool, predicates: predicates)
    kept = batches.flat_map do |batch|
      (0...batch.row_count).compact_map do |i|
        index = (selection = batch.selection) ? selection[i].to_i : i
        batch.columns.map { |column| Arrow::DuckLake::SQL::Scalars.get(column, index) } if filter.matches?(batch, index)
      end
    end
    batches.each(&.release)
    kept.sort_by!(&.to_s)
  end
  found[0].to_s.should eq(found[1].to_s) # NaN is not equal to itself
  found[0]
end

# Returns all rows as DuckDB prints them, for comparison with what it returned. Blobs are hexadecimal.
def texts(table, pool : Arrow::MemoryPool) : Array(Array(String?))
  batches = table.read_batches(pool: pool)
  columns = table.state.columns
  result = batches.flat_map do |batch|
    (0...batch.row_count).map do |i|
      index = (selection = batch.selection) ? selection[i].to_i : i
      batch.columns.map_with_index { |column, c| Arrow::DuckLake::SQL::Scalars.get(column, index).try { |value| value.is_a?(Bytes) && columns[c].type == "blob" ? value.hexstring : Arrow::DuckLake::SQL::Text.format(value, columns[c]) } }
    end
  end
  batches.each(&.release)
  result.sort_by! { |row| row.map { |value| value || "" } }
end

# Creates a lake from a fixture and returns the path of its catalog.
def restore(name : String, dir : String) : String
  path = "#{dir}/#{name}.sqlite"
  DB.open("sqlite3://#{path}") do |db|
    db.using_connection do |connection|
      File.read("#{FIXTURES}/#{name}/catalog.sql").split(";\n").each { |statement| connection.exec(statement) unless statement.blank? }
    end
  end
  FileUtils.cp_r("#{FIXTURES}/#{name}/data", "#{dir}/data") if Dir.exists?("#{FIXTURES}/#{name}/data")
  path
end

# The fixtures are lakes that DuckDB made, as dumps of the SQLite catalog, with the rows that
# DuckDB returned for every snapshot at which a table changed.
def expect_same(lake : Lake, name : String, pool : Arrow::MemoryPool) : Nil
  expected = JSON.parse(File.read("#{FIXTURES}/#{name}/expected.json"))
  expected["tables"].as_h.each do |table_name, states|
    schema_name, _, short = table_name.rpartition('.')
    states.as_a.each_with_index do |state, i|
      id = state["snapshot"].as_i64
      last = i + 1 < states.size ? states[i + 1]["snapshot"].as_i64 - 1 : id
      [id, last].uniq.each do |snapshot|
        table = lake.table_at_snapshot(schema_name, short, snapshot)
        table.schema.column_names.should eq(state["names"].as_a.map(&.as_s))
        want = state["rows"].as_a.map(&.as_a.map(&.as_s?))
        texts(table, pool).should eq(want.sort_by! { |row| row.map { |value| value || "" } })
      end
    end
  end
end
