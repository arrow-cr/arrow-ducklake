require "json"
require "sync"
require "uuid"
require "arrow-array"
require "arrow-select"
require "arrow-predicate"
require "arrow-stats"
require "arrow-parquet"
require "arrow-dataset"
require "object-store"

require "./arrow/ducklake/errors"
require "./arrow/ducklake/types"
require "./arrow/ducklake/metadata"
require "./arrow/ducklake/stats"
require "./arrow/ducklake/pruner"
require "./arrow/ducklake/scan"
require "./arrow/ducklake/catalog"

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
    VERSION = "1.0.0"
  end
end
