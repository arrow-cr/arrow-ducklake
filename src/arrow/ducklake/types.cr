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
        case dt.kind
        when .boolean?
          Arrow::BooleanArray.from_nullable(Array(Bool?).new(length, nil), pool: pool)
        when .int8?
          alloc_null_primitive(Int8, dt, length, pool)
        when .int16?
          alloc_null_primitive(Int16, dt, length, pool)
        when .int32?, .date32?
          alloc_null_primitive(Int32, dt, length, pool)
        when .int64?, .timestamp?, .duration?
          alloc_null_primitive(Int64, dt, length, pool)
        when .uint8?
          alloc_null_primitive(UInt8, dt, length, pool)
        when .uint16?
          alloc_null_primitive(UInt16, dt, length, pool)
        when .uint32?
          alloc_null_primitive(UInt32, dt, length, pool)
        when .uint64?
          alloc_null_primitive(UInt64, dt, length, pool)
        when .float32?
          alloc_null_primitive(Float32, dt, length, pool)
        when .float64?
          alloc_null_primitive(Float64, dt, length, pool)
        when .utf8_view?
          Arrow::Utf8ViewArray.from_nullable(Array(String?).new(length, nil), pool: pool)
        when .binary_view?
          Arrow::BinaryViewArray.from_nullable(Array(Bytes?).new(length, nil), pool: pool)
        else
          raise Arrow::UnsupportedError.new("Cannot synthesize null column for evolved DuckLake type #{dt}")
        end
      end

      # Synthesizes an all-null `Arrow::RecordBatch` with `row_count` rows matching `schema`.
      def null_batch(
        schema : Arrow::Schema,
        row_count : Int32,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Arrow::RecordBatch
        cols = Array(Arrow::ColumnArray).new(schema.size)
        begin
          schema.fields.each do |field|
            cols << null_array(field.data_type, row_count, pool)
          end
          Arrow::RecordBatch.new(schema, cols, row_count)
        rescue ex
          cols.each(&.release)
          raise ex
        end
      end

      private def alloc_null_primitive(
        type : T.class,
        dt : Arrow::DataType,
        length : Int32,
        pool : Arrow::MemoryPool,
      ) : Arrow::PrimitiveArray(T) forall T
        buf = Arrow::AlignedBuffer.allocate(length.to_i64 * sizeof(T).to_i64, pool: pool, zero: true)
        begin
          vb = Arrow::ValidityBitmap.new_filled(length, false, pool: pool)
          Arrow::PrimitiveArray(T).new(buf, length, vb, dt)
        rescue ex
          buf.release
          raise ex
        end
      end
    end
  end
end
