require "json"
require "sync"
require "uuid"
require "arrow-array"
require "arrow-select"
require "arrow-parquet"
require "object-store"

require "./arrow/ducklake/errors"
require "./arrow/ducklake/types"
require "./arrow/ducklake/metadata"
require "./arrow/ducklake/stats"
require "./arrow/ducklake/pruner"
require "./arrow/ducklake/scan"
require "./arrow/ducklake/catalog"

module Arrow
  module DuckLake
    VERSION = "0.1.0"
  end
end
