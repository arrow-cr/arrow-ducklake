module Arrow
  module DuckLake
    module SQL
      # Names of the types of macro parameters. DuckDB refuses to load any macro of a lake in
      # which one of them has a type it cannot parse, so they are checked before they are stored.
      module MacroTypes
        # Types DuckLake knows, all in lower case.
        NAMES = %w(
          boolean int8 int16 int32 int64 int128 uint8 uint16 uint32 uint64 uint128 float32 float64
          time time_ns timetz date timestamp timestamp_us timestamp_ms timestamp_ns timestamp_s
          timestamptz timestamptz_ns interval varchar blob uuid json variant geometry null unknown
        ).to_set

        # SQL names of the same types.
        ALIASES = {
          "bool" => "boolean", "logical" => "boolean", "tinyint" => "int8", "smallint" => "int16", "short" => "int16",
          "integer" => "int32", "int" => "int32", "signed" => "int32", "bigint" => "int64", "long" => "int64", "hugeint" => "int128",
          "utinyint" => "uint8", "usmallint" => "uint16", "uinteger" => "uint32", "ubigint" => "uint64", "uhugeint" => "uint128",
          "float" => "float32", "real" => "float32", "double" => "float64", "double precision" => "float64",
          "text" => "varchar", "string" => "varchar", "char" => "varchar", "bytea" => "blob", "binary" => "blob", "varbinary" => "blob",
          "datetime" => "timestamp", "timestamp with time zone" => "timestamptz", "time with time zone" => "timetz",
        }

        # The DuckLake name of `type`, or `unknown` when there is none. Raises `ArgumentError`
        # for a type that no macro parameter can have.
        def self.normalize(type : String?) : String
          return "unknown" unless type
          name = type.strip.downcase
          name = ALIASES[name]? || name
          return name if NAMES.includes?(name)
          if match = name.match(/\A(?:decimal|numeric)\s*\(\s*(\d{1,2})\s*(?:,\s*(\d{1,2})\s*)?\)\z/)
            width, scale = match[1].to_i, (match[2]? || "0").to_i
            return "decimal(#{width},#{scale})" if 1 <= width <= 38 && scale <= width
          end
          raise ArgumentError.new("#{type.inspect} is not the type of a DuckLake macro parameter")
        end
      end
    end
  end
end
