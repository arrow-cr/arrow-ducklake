module Arrow
  module DuckLake
    # Bidirectional mapping between DuckLake SQL column type strings and `Arrow::DataType`,
    # plus typed null-column synthesis for schema evolution.
    module Types
      extend self

      def from_arrow_type(dt : Arrow::DataType) : String
        case dt.kind
        when .boolean?     then "BOOLEAN"
        when .int8?        then "TINYINT"
        when .int16?       then "SMALLINT"
        when .int32?       then "INTEGER"
        when .int64?       then "BIGINT"
        when .uint8?       then "UTINYINT"
        when .uint16?      then "USMALLINT"
        when .uint32?      then "UINTEGER"
        when .uint64?      then "UBIGINT"
        when .float32?     then "FLOAT"
        when .float64?     then "DOUBLE"
        when .utf8_view?   then "VARCHAR"
        when .binary_view? then "BLOB"
        when .date32?      then "DATE"
        when .timestamp?
          tu = case dt.time_unit || Arrow::TimeUnit::Nanosecond
               when .second?      then "S"
               when .millisecond? then "MS"
               when .microsecond? then "US"
               else                    "NS"
               end
          dt.timezone ? "TIMESTAMPTZ_#{tu}" : "TIMESTAMP_#{tu}"
        else
          raise Arrow::UnsupportedError.new("DuckLake does not support column type #{dt}")
        end
      end

      def to_arrow_type(type_str : String) : Arrow::DataType
        case type_str.strip.upcase
        when "BOOLEAN", "BOOL"               then Arrow::DataType.boolean
        when "TINYINT", "INT8"               then Arrow::DataType.int8
        when "SMALLINT", "INT16"             then Arrow::DataType.int16
        when "INTEGER", "INT", "INT32"       then Arrow::DataType.int32
        when "BIGINT", "LONG", "INT64"       then Arrow::DataType.int64
        when "UTINYINT", "UINT8"             then Arrow::DataType.uint8
        when "USMALLINT", "UINT16"           then Arrow::DataType.uint16
        when "UINTEGER", "UINT32"            then Arrow::DataType.uint32
        when "UBIGINT", "UINT64"             then Arrow::DataType.uint64
        when "FLOAT", "FLOAT32"              then Arrow::DataType.float32
        when "DOUBLE", "FLOAT64"             then Arrow::DataType.float64
        when "VARCHAR", "STRING", "TEXT"     then Arrow::DataType.utf8_view
        when "BLOB", "BINARY", "BYTEA"       then Arrow::DataType.binary_view
        when "DATE"                          then Arrow::DataType.date32
        when "TIMESTAMP", "TIMESTAMP_NS"     then Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond, nil)
        when "TIMESTAMP_US"                  then Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond, nil)
        when "TIMESTAMP_MS"                  then Arrow::DataType.timestamp(Arrow::TimeUnit::Millisecond, nil)
        when "TIMESTAMP_S"                   then Arrow::DataType.timestamp(Arrow::TimeUnit::Second, nil)
        when "TIMESTAMPTZ", "TIMESTAMPTZ_NS" then Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond, "UTC")
        when "TIMESTAMPTZ_US"                then Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond, "UTC")
        when "TIMESTAMPTZ_MS"                then Arrow::DataType.timestamp(Arrow::TimeUnit::Millisecond, "UTC")
        when "TIMESTAMPTZ_S"                 then Arrow::DataType.timestamp(Arrow::TimeUnit::Second, "UTC")
        else
          raise Arrow::UnsupportedError.new("Unsupported DuckLake column type: #{type_str.inspect}")
        end
      end

      # Synthesizes an all-null typed `Arrow::ColumnArray` of length `length` for
      # columns added via schema evolution when reading older Parquet files.
      def null_array(
        dt : Arrow::DataType,
        length : Int32,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Arrow::ColumnArray
        Arrow::Dataset::ParquetScanHelpers.null_array(dt, length, pool)
      end

      # Synthesizes an all-null `Arrow::RecordBatch` with `row_count` rows matching `schema`.
      def null_batch(
        schema : Arrow::Schema,
        row_count : Int32,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Arrow::RecordBatch
        Arrow::Dataset::ParquetScanHelpers.build_null_batch(schema, row_count, pool)
      end
    end
  end
end
