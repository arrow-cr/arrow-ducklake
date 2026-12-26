module Arrow
  module DuckLake
    # Bidirectional mapping between DuckLake SQL column type strings and `Arrow::DataType`.
    #
    # ```
    # sql_type = Arrow::DuckLake::Types.from_arrow_type(Arrow::DataType.int64)
    # sql_type # => "BIGINT"
    #
    # arrow_type = Arrow::DuckLake::Types.to_arrow_type("TIMESTAMPTZ_US")
    # arrow_type # => Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond, "UTC")
    # ```
    module Types
      extend self

      # Converts an `Arrow::DataType` to its canonical DuckLake SQL type name
      # (for example, `BIGINT`, `DOUBLE`, `VARCHAR`, `DATE`, or `TIMESTAMPTZ_US`).
      #
      # Raises `Arrow::UnsupportedError` if `dt` is not supported by DuckLake.
      #
      # ```
      # Arrow::DuckLake::Types.from_arrow_type(Arrow::DataType.utf8_view) # => "VARCHAR"
      # Arrow::DuckLake::Types.from_arrow_type(Arrow::DataType.float64)   # => "DOUBLE"
      # ```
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
        when .decimal128?  then "DECIMAL(#{dt.decimal_precision},#{dt.decimal_scale})"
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

      # Parses a DuckLake SQL column type string (case-insensitive, supporting common
      # SQL aliases such as `INT`, `LONG`, `STRING`, `TEXT`, `BYTEA`, and `TIMESTAMP_*`)
      # into its corresponding `Arrow::DataType`.
      #
      # Raises `Arrow::UnsupportedError` for unrecognized type names.
      #
      # ```
      # Arrow::DuckLake::Types.to_arrow_type("BIGINT") # => Arrow::DataType.int64
      # Arrow::DuckLake::Types.to_arrow_type("text")   # => Arrow::DataType.utf8_view
      # ```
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
        when /\ADECIMAL\((\d{1,2}),\s*(\d{1,2})\)\z/
          precision, scale = $1.to_i, $2.to_i
          raise Arrow::UnsupportedError.new("Unsupported DuckLake column type: #{type_str.inspect}") unless scale <= precision && 1 <= precision <= 38
          Arrow::DataType.decimal128(precision, scale)
        else
          raise Arrow::UnsupportedError.new("Unsupported DuckLake column type: #{type_str.inspect}")
        end
      end
    end
  end
end
