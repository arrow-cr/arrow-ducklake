require "bit_array"
require "digest/crc32"
require "digest/md5"
require "json"
require "sync"
require "uri"
require "uuid"
require "arrow-array"
require "arrow-select"
require "arrow-predicate"
require "arrow-stats"
require "arrow-parquet"
require "arrow-dataset"
require "arrow-variant"
require "object-store"

require "./arrow/ducklake/errors"
require "./arrow/ducklake/types"
require "./arrow/ducklake/metadata"
require "./arrow/ducklake/metadata_delta"
require "./arrow/ducklake/leftovers"
require "./arrow/ducklake/stats"
require "./arrow/ducklake/pruner"
require "./arrow/ducklake/scan"
require "./arrow/ducklake/catalog"
require "./arrow/ducklake/sql/backend"
require "./arrow/ducklake/sql/pool"
require "./arrow/ducklake/sql/values"
require "./arrow/ducklake/sql/convert"
require "./arrow/ducklake/sql/layout"
require "./arrow/ducklake/sql/records"
require "./arrow/ducklake/sql/nested"
require "./arrow/ducklake/sql/geometry"
require "./arrow/ducklake/sql/macro_types"
require "./arrow/ducklake/sql/expression"
require "./arrow/ducklake/sql/changes"
require "./arrow/ducklake/sql/encryption"
require "./arrow/ducklake/sql/storage"
require "./arrow/ducklake/sql/state"
require "./arrow/ducklake/sql/partition"
require "./arrow/ducklake/sql/footer"
require "./arrow/ducklake/sql/puffin"
require "./arrow/ducklake/sql/row_filter"
require "./arrow/ducklake/sql/reader"
require "./arrow/ducklake/sql/file_filter"
require "./arrow/ducklake/sql/index"
require "./arrow/ducklake/sql/scan"
require "./arrow/ducklake/sql/writer"
require "./arrow/ducklake/sql/sorter"
require "./arrow/ducklake/sql/commit"
require "./arrow/ducklake/sql/change"
require "./arrow/ducklake/sql/catalog"
require "./arrow/ducklake/sql/ddl"
require "./arrow/ducklake/sql/dml"
require "./arrow/ducklake/sql/merge"
require "./arrow/ducklake/sql/table"
require "./arrow/ducklake/sql/adder"
require "./arrow/ducklake/sql/compactor"
require "./arrow/ducklake/sql/maintenance"
require "./arrow/ducklake/sql/feed"
require "./arrow/ducklake/sql/importer"
require "./arrow/ducklake/sql/location"

# Top-level namespace for Apache Arrow Crystal shards, extended here with
# `Arrow::DuckLake`.
module Arrow
  # Pure-Crystal Arrow-native DuckLake lakehouse table format and catalog engine
  # built over `ObjectStore`, `Arrow::Parquet`, and `Arrow::Dataset`.
  #
  # ```
  # require "arrow-ducklake"
  #
  # pool = Arrow::MemoryPool.new
  # store = ObjectStore::MemoryObjectStore.new
  # catalog = Arrow::DuckLake::Catalog.open(store, "warehouse")
  # catalog.create_schema("analytics")
  #
  # schema = Arrow::Schema.new([
  #   Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
  #   Arrow::Field.new("amount", Arrow::DataType.float64, nullable: false),
  # ])
  # catalog.create_table("analytics", "sales", schema)
  # tbl = catalog.table("analytics", "sales")
  #
  # batch = Arrow::RecordBatch.new(schema, [
  #   Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
  #   Arrow::Float64Array.from_values([10.0, 250.0], pool: pool),
  # ] of Arrow::ColumnArray)
  # begin
  #   tbl.append([batch], pool: pool)
  # ensure
  #   batch.release
  # end
  #
  # batches = tbl.read_batches(predicates: [Arrow::Predicate.gt("amount", 100.0)], pool: pool)
  # batches.each(&.release)
  # ```
  module DuckLake
    # Semantic version of the `arrow-ducklake` shard.
    VERSION = "1.0.5"
  end
end
