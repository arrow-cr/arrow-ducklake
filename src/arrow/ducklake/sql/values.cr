module Arrow
  module DuckLake
    module SQL
      # Maps the column types of the DuckLake specification to Arrow types.
      module ColumnTypes
        extend self

        # Key of the field metadata that names the DuckLake type where the Arrow type does not tell:
        # `uint128` for decimals and `timetz` for times.
        TYPE_KEY = "ducklake.type"

        private EXTENSION_KEY  = "ARROW:extension:name"
        private EXTENSION_DATA = "ARROW:extension:metadata"
        private LOGICAL_KEY    = Arrow::Parquet::SchemaElement::LOGICAL_TYPE_KEY

        # Arrow type of 128-bit integers, which have up to 39 digits.
        INT128 = Arrow::DataType.decimal256(39, 0)
        # Arrow type of UUIDs.
        UUID = Arrow::DataType.fixed_size_binary(16)
        # Arrow type of Variants: the binary metadata and value of the Parquet format.
        VARIANT = Arrow::DataType.struct_type([
          Arrow::Field.new("metadata", Arrow::DataType.binary_view, nullable: false), Arrow::Field.new("value", Arrow::DataType.binary_view, nullable: false),
        ])

        # DuckLake types with fields or elements.
        NESTED = {"struct", "list", "map"}

        # Returns the DuckLake type of `type`. Raises `Arrow::UnsupportedError` if there is none.
        #
        # Zoned timestamps in seconds or milliseconds become microseconds, as in DuckDB.
        def from_arrow(type : Arrow::DataType) : String
          from_arrow(Arrow::Field.new("", type))
        end

        # Returns the DuckLake type of a column like `field`, whose metadata tells 128-bit integers,
        # times with a zone, JSON, Variants and geometry apart from types that are stored alike.
        # Raises `Arrow::UnsupportedError` if there is none.
        def from_arrow(field : Arrow::Field) : String
          type = field.data_type
          if special = special_type(field)
            return special
          end
          case type.kind
          when .boolean?            then "boolean"
          when .int8?               then "int8"
          when .int16?              then "int16"
          when .int32?              then "int32"
          when .int64?              then "int64"
          when .uint8?              then "uint8"
          when .uint16?             then "uint16"
          when .uint32?             then "uint32"
          when .uint64?             then "uint64"
          when .float16?, .float32? then "float32"
          when .float64?            then "float64"
          when .utf8_view?          then "varchar"
          when .binary_view?        then "blob"
          when .fixed_size_binary?  then "blob"
          when .date32?             then "date"
          when .date64?             then "timestamp_ms"
          when .null?               then "null"
          when .interval?           then "interval"
          when .time32?             then "time"
          when .time64?             then type.time_unit.try(&.nanosecond?) ? "time_ns" : "time"
          when .struct?
            raise Arrow::UnsupportedError.new("DuckLake structs need at least one field") if type.struct_fields.empty?
            "struct"
          when .map?                                  then "map"
          when .list?, .list_view?, .fixed_size_list? then "list"
          when .dictionary?                           then from_arrow(type.dict_value_field)
          when .decimal32?, .decimal64?, .decimal128?, .decimal256?
            raise Arrow::UnsupportedError.new("DuckLake does not support negative decimal scales") if type.decimal_scale < 0
            return "int128" if type == INT128
            raise Arrow::UnsupportedError.new("DuckLake does not support decimals with more than 38 digits, except #{INT128} for int128") if type.decimal_precision > 38
            "decimal(#{type.decimal_precision},#{type.decimal_scale})"
          when .timestamp?
            nanos = (type.time_unit || Arrow::TimeUnit::Nanosecond).nanosecond?
            return nanos ? "timestamptz_ns" : "timestamptz" if type.timezone
            case type.time_unit
            when Arrow::TimeUnit::Second      then "timestamp_s"
            when Arrow::TimeUnit::Millisecond then "timestamp_ms"
            when Arrow::TimeUnit::Microsecond then "timestamp"
            else                                   "timestamp_ns"
            end
          else
            raise Arrow::UnsupportedError.new("DuckLake columns of type #{type} are not supported")
          end
        end

        # Type that the metadata of a field asks for, if its Arrow type can hold it.
        private def special_type(field : Arrow::Field) : String?
          metadata = field.metadata || return
          type = field.data_type
          case name = metadata[TYPE_KEY]?
          when "int128", "uint128" then return name if type.decimal? && type.decimal_scale == 0
          when "timetz"            then return name if type.time?
          when "geometry"          then return name if type.kind.binary_view?
          end
          extension = metadata[EXTENSION_KEY]?
          logical = metadata[LOGICAL_KEY]?
          case
          when logical == "GEOMETRY" || extension == "geoarrow.wkb" then "geometry" if type.kind.binary_view?
          when logical == "JSON" || extension == "arrow.json"       then "json" if type.kind.utf8_view?
          when logical == "UUID" || extension == "arrow.uuid"       then "uuid" if type.fixed_size_binary? && type.fixed_byte_width == 16
          when logical == "VARIANT" || extension == "arrow.parquet.variant"
            "variant" if type.struct? && {"metadata", "value"}.all? { |part| type.struct_fields.any?(&.[0].==(part)) }
          end
        end

        # Returns the Arrow type of a column of the DuckLake type `name`, or `nil` if there is none
        # or if it depends on the fields of the column.
        def to_arrow?(name : String) : Arrow::DataType?
          case name
          when "boolean"                   then Arrow::DataType.boolean
          when "int8"                      then Arrow::DataType.int8
          when "int16"                     then Arrow::DataType.int16
          when "int32"                     then Arrow::DataType.int32
          when "int64"                     then Arrow::DataType.int64
          when "int128", "uint128"         then INT128
          when "uint8"                     then Arrow::DataType.uint8
          when "uint16"                    then Arrow::DataType.uint16
          when "uint32"                    then Arrow::DataType.uint32
          when "uint64"                    then Arrow::DataType.uint64
          when "float32"                   then Arrow::DataType.float32
          when "float64"                   then Arrow::DataType.float64
          when "varchar", "json"           then Arrow::DataType.utf8_view
          when "blob", "geometry"          then Arrow::DataType.binary_view
          when "uuid"                      then UUID
          when "variant"                   then VARIANT
          when "null"                      then Arrow::DataType.null
          when "interval"                  then Arrow::DataType.interval
          when "time", "timetz"            then Arrow::DataType.time64(Arrow::TimeUnit::Microsecond)
          when "time_ns"                   then Arrow::DataType.time64(Arrow::TimeUnit::Nanosecond)
          when "date"                      then Arrow::DataType.date32
          when "timestamp", "timestamp_us" then Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond)
          when "timestamp_ns"              then Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond)
          when "timestamp_ms"              then Arrow::DataType.timestamp(Arrow::TimeUnit::Millisecond)
          when "timestamp_s"               then Arrow::DataType.timestamp(Arrow::TimeUnit::Second)
          when "timestamptz"               then Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond, "UTC")
          when "timestamptz_ns"            then Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond, "UTC")
          when /\Adecimal\((\d{1,2}),(\d{1,2})\)\z/
            precision, scale = $1.to_i, $2.to_i
            Arrow::DataType.decimal128(precision, scale) if 1 <= precision <= 38 && scale <= precision
          end
        end

        # Returns the Arrow type of a column of the DuckLake type `name`. Raises
        # `Arrow::UnsupportedError` for types that the specification does not have, and for structs,
        # lists and maps, whose type `ColumnInfo#arrow_type` tells.
        def to_arrow(name : String, column : String? = nil) : Arrow::DataType
          to_arrow?(name) || raise Arrow::UnsupportedError.new("DuckLake type #{name.inspect}#{" of column #{column.inspect}" if column} is not supported")
        end

        # :nodoc:
        #
        # Metadata of the Arrow field for a column of the DuckLake type `name`.
        def metadata(name : String) : Hash(String, String)?
          case name
          when "int128", "uint128" then {TYPE_KEY => name}
          when "timetz"            then {TYPE_KEY => name, LOGICAL_KEY => "TIME(MICROS,true)"}
          when "geometry"          then {LOGICAL_KEY => "GEOMETRY"}
          when "json"              then {EXTENSION_KEY => "arrow.json", EXTENSION_DATA => ""}
          when "uuid"              then {EXTENSION_KEY => "arrow.uuid", EXTENSION_DATA => ""}
          when "variant"           then {EXTENSION_KEY => "arrow.parquet.variant", EXTENSION_DATA => ""}
          end
        end

        # Types that never change to or from another one.
        private FIXED = {"json", "blob", "geometry", "variant", "null", "interval", "uuid", "time", "time_ns", "timetz", "struct", "list", "map"}

        # Returns `true` if a column may change from type `from` to type `to` without rewriting
        # files, by the rules of DuckDB's extension: no value of `from` is lost.
        def promotable?(from : String, to : String) : Bool
          return true if from == to
          return false if from.in?(FIXED) || to.in?(FIXED)
          return from.in?("int8", "int16", "int32", "int64") && to == "int128" || from.starts_with?("uint") && to.in?("int128", "uint128") && from != "uint128" if to.ends_with?("int128")
          return to.in?("float32", "float64") if from.ends_with?("int128")
          source, target = to_arrow?(from), to_arrow?(to)
          return false unless source && target
          Convert.lossless?(source, target) && !(source.kind.timestamp? && target.kind.timestamp? && source.timezone.nil? != target.timezone.nil?)
        end
      end

      class Datums
      end

      # A single column value: dates in days, times and timestamps in units of their type, decimals
      # as unscaled integers, 128-bit integers as `Arrow::Int256`, UUIDs as 16 bytes, and values of
      # nested types and Variants as `Datums`.
      alias Scalar = Arrow::PredicateValue | Arrow::Int256 | Arrow::IntervalMonthDayNano | Datums

      # A value with parts: the elements of a list, the fields of a struct in order, or the entries
      # of a map, each of them `Datums` with a key and a value.
      class Datums
        include Indexable(Scalar)

        getter items : Array(Scalar)

        def initialize(@items : Array(Scalar))
        end

        # Creates one with the given parts.
        def self.of(*items) : Datums
          list = Array(Scalar).new(items.size)
          items.each { |item| list << item }
          new(list)
        end

        def size : Int32
          @items.size
        end

        def unsafe_fetch(index : Int) : Scalar
          @items.unsafe_fetch(index)
        end

        def_equals_and_hash @items

        def to_s(io : IO) : Nil
          @items.inspect(io)
        end

        def inspect(io : IO) : Nil
          to_s(io)
        end
      end

      # :nodoc:
      #
      # Returns `value` for a comparison with a predicate, or `nil` if it has no such form.
      def self.predicate_value(value : Scalar) : Arrow::PredicateValue
        case value
        when Arrow::Int256 then value.to_i128 if Arrow::Int256.new(Int128::MIN) <= value <= Arrow::Int256.new(Int128::MAX)
        when Datums, Arrow::IntervalMonthDayNano
          nil
        else value
        end
      end

      # Text form of values in the catalog, which is DuckDB's `CAST(value AS VARCHAR)`.
      module Text
        extend self

        DATE_MAX = Int32::MAX
        TS_MAX   = Int64::MAX

        # Formats `value` of `type`.
        def format(value : Scalar, type : Arrow::DataType) : String
          case value
          when Nil     then raise ArgumentError.new("NULL has no text form")
          when Bool    then value ? "true" : "false"
          when Float32 then format_float(value)
          when Float64 then format_float(value)
          when Bytes   then type.fixed_size_binary? && value.size == 16 ? format_uuid(value) : value.hexstring
          when String  then value
          when Int128  then format_decimal(value, type)
          when Int32   then type.kind.date32? ? format_date(value) : value.to_s
          when Int64
            case type.kind
            when .timestamp? then format_timestamp(value, type)
            when .time64?    then format_time(value, type)
            else                  value.to_s
            end
          when Arrow::IntervalMonthDayNano then format_interval(value)
          when Datums                      then raise ArgumentError.new("A value of type #{type} needs a column to be formatted")
          else                                  value.to_s
          end
        end

        # Parses text of `type`. Returns `nil` if it is not a valid value.
        def parse?(text : String, type : Arrow::DataType) : Scalar
          return unless text.valid_encoding?
          case type.kind
          when .boolean?
            case text.downcase
            when "true", "1", "t"  then true
            when "false", "0", "f" then false
            end
          when .int8?        then text.to_i8?
          when .int16?       then text.to_i16?
          when .int32?       then text.to_i32?
          when .int64?       then text.to_i64?
          when .uint8?       then text.to_u8?
          when .uint16?      then text.to_u16?
          when .uint32?      then text.to_u32?
          when .uint64?      then text.to_u64?
          when .float32?     then text.to_f32?
          when .float64?     then text.to_f64?
          when .utf8_view?   then text
          when .binary_view? then text.hexbytes?
          when .date32?      then parse_date(text)
          when .timestamp?   then parse_timestamp(text, type)
          when .decimal128?  then parse_decimal(text, type)
          when .decimal256?  then parse_integer(text)
          when .time64?      then parse_time(text, type)
          when .interval?    then parse_interval(text)
          when .fixed_size_binary?
            text.size == 36 && type.fixed_byte_width == 16 ? ::UUID.parse?(text).try(&.bytes.to_slice.dup) : nil
          end
        end

        # Parses text of `type`. Raises `DuckLakeError` if it is not a valid value.
        def parse(text : String, type : Arrow::DataType) : Scalar
          value = parse?(text, type)
          raise DuckLakeError.new("Corrupt DuckLake catalog: #{text.inspect} is not a value of type #{type}") if value.nil?
          value
        end

        # Splits days since 1970-01-01 into year, month and day of the proleptic Gregorian calendar.
        def civil(days : Int64) : {Int64, Int32, Int32}
          z = days + 719_468
          era = z // 146_097
          doe = z - era * 146_097
          yoe = (doe - doe // 1460 + doe // 36_524 - doe // 146_096) // 365
          doy = doe - (365 * yoe + yoe // 4 - yoe // 100)
          mp = (5 * doy + 2) // 153
          month = mp < 10 ? mp + 3 : mp - 9
          year = yoe + era * 400 + (month <= 2 ? 1 : 0)
          {year, month.to_i32, (doy - (153 * mp + 2) // 5 + 1).to_i32}
        end

        # Returns the days since 1970-01-01 of a calendar date.
        def days(year : Int64, month : Int32, day : Int32) : Int64
          year -= 1 if month <= 2
          era = year // 400
          yoe = year - era * 400
          doy = (153 * (month + (month > 2 ? -3 : 9)) + 2) // 5 + day - 1
          era * 146_097 + yoe * 365 + yoe // 4 - yoe // 100 + doy - 719_468
        end

        # Returns the ticks per second of a timestamp type.
        def ticks(type : Arrow::DataType) : Int64
          case type.time_unit
          when Arrow::TimeUnit::Second      then 1_i64
          when Arrow::TimeUnit::Millisecond then 1_000_i64
          when Arrow::TimeUnit::Microsecond then 1_000_000_i64
          else                                   1_000_000_000_i64
          end
        end

        private def format_uuid(bytes : Bytes) : String
          ::UUID.new(bytes).to_s
        end

        # 128-bit integers of either sign.
        private def parse_integer(text : String) : Scalar
          return unless text.matches?(/\A[+-]?\d{1,39}\z/)
          value = if text.starts_with?('-')
                    text.to_i128?.try { |number| Arrow::Int256.new(number) }
                  else
                    text.to_u128?.try { |number| Arrow::Int256.new(number) }
                  end
          value.as(Scalar)
        end

        private def format_time(value : Int64, type : Arrow::DataType) : String
          String.build { |io| time_of_day(io, value, ticks(type)) }
        end

        # Writes ticks since midnight, or of a duration, as `HH:MM:SS[.f]`.
        private def time_of_day(io : IO, value : Int64, per_second : Int64) : Nil
          seconds, fraction = value.tdiv(per_second), value.remainder(per_second).abs
          io << '-' if value < 0
          seconds = seconds.abs
          (seconds // 3600).to_s(io, precision: 2)
          io << ':'
          (seconds % 3600 // 60).to_s(io, precision: 2)
          io << ':'
          (seconds % 60).to_s(io, precision: 2)
          return if fraction == 0
          io << '.' << fraction.to_s.rjust(per_second.to_s.size - 1, '0').rstrip('0')
        end

        # A time with an offset becomes the time in UTC.
        private def parse_time(text : String, type : Arrow::DataType) : Scalar
          match = text.match(/\A(\d{1,2}):(\d{2})(?::(\d{2})(?:\.(\d{1,9}))?)?(?:Z|([+-])(\d{2})(?::?(\d{2})(?::?(\d{2}))?)?)?\z/)
          return unless match
          hours, minutes, seconds = match[1].to_i64, match[2].to_i64, match[3]?.try(&.to_i64) || 0_i64
          return if hours > 24 || minutes > 59 || seconds > 59
          per_second = ticks(type)
          value = (hours * 3600 + minutes * 60 + seconds) * per_second + (match[4]? || "").ljust(9, '0').to_i64 // (1_000_000_000 // per_second)
          day = 86_400_i64 * per_second
          return if value > day
          if sign = match[5]?
            shift = (match[6].to_i64 * 3600 + (match[7]?.try(&.to_i64) || 0_i64) * 60 + (match[8]?.try(&.to_i64) || 0_i64)) * per_second
            return value if shift == 0
            value = (sign == "-" ? value + shift : value - shift) % day
          end
          value
        end

        private def format_interval(value : Arrow::IntervalMonthDayNano) : String
          parts = [] of String
          years, months = value.months.tdiv(12), value.months.remainder(12)
          { {years, "year"}, {months, "month"}, {value.days, "day"} }.each do |count, unit|
            parts << "#{count} #{unit}#{"s" unless count.abs == 1}" unless count == 0
          end
          nanos = value.nanoseconds
          parts << String.build { |io| time_of_day(io, nanos, 1_000_000_000_i64) } if nanos != 0 || parts.empty?
          parts.join(' ')
        end

        # Months, days and nanoseconds in the units of an interval, by the names that DuckDB knows.
        private UNITS = {
          {"millennium millennia mil mils", 12_000_i64, 0_i64, 0_i64}, {"century centuries cent c", 1200_i64, 0_i64, 0_i64},
          {"decade decades dec decs", 120_i64, 0_i64, 0_i64}, {"year years yr yrs y", 12_i64, 0_i64, 0_i64},
          {"quarter quarters", 3_i64, 0_i64, 0_i64}, {"month months mon mons", 1_i64, 0_i64, 0_i64},
          {"week weeks w", 0_i64, 7_i64, 0_i64}, {"day days dayofmonth d", 0_i64, 1_i64, 0_i64},
          {"hour hours hr hrs h", 0_i64, 0_i64, 3_600_000_000_000_i64}, {"minute minutes min mins m", 0_i64, 0_i64, 60_000_000_000_i64},
          {"second seconds sec secs s", 0_i64, 0_i64, 1_000_000_000_i64},
          {"millisecond milliseconds msecond mseconds msec msecs ms", 0_i64, 0_i64, 1_000_000_i64},
          {"microsecond microseconds usecond useconds usec usecs us", 0_i64, 0_i64, 1000_i64}, {"nanosecond nanoseconds", 0_i64, 0_i64, 1_i64},
        }.to_a.flat_map { |unit| unit[0].split.map { |name| {name, {unit[1], unit[2], unit[3]}} } }.to_h

        private INTERVAL_TIME = /\A\s*(-?)(\d{1,9}):(\d{1,2})(?::(\d{1,2})(?:\.(\d{1,9})\d*)?)?\s*\z/
        private INTERVAL_PART = /\A\s*(-?)(\d{1,18})(?:\.(\d{0,18}))?\s*([a-z]*)(?=[\s\d-]|\z)/

        # Accepts numbers with units, such as `1 year 2 mons -3 days`, followed by a time or by `ago`.
        # A number alone counts seconds.
        private def parse_interval(text : String) : Scalar
          return if text.bytesize > 1000
          rest = text.downcase
          sign = 1_i64
          if ago = rest.match(/\s*ago\s*\z/)
            rest = ago.pre_match
            # DuckDB stops at a time, and does not see what follows it
            sign = -1_i64 unless rest.includes?(':')
          end
          return if rest.blank?
          months = days = nanos = 0_i64
          until rest.blank?
            if match = rest.match(INTERVAL_TIME)
              return if match[3].to_i > 59 || (match[4]?.try(&.to_i) || 0) > 59
              time = (match[2].to_i64 * 3600 + match[3].to_i64 * 60 + (match[4]?.try(&.to_i64) || 0_i64)) * 1_000_000_000 + (match[5]? || "").ljust(9, '0').to_i64
              nanos += match[1] == "-" ? -time : time
            elsif match = rest.match(INTERVAL_PART)
              return if match[4].empty? && match[0].size < text.rstrip.size
              unit = UNITS[match[4].empty? ? "s" : match[4]]? || return
              count = match[2].to_i64
              part = "0.#{match[3]?}0".to_f64
              count, part = -count, -part if match[1] == "-"
              months += count * unit[0]
              days += count * unit[1]
              nanos += count * unit[2]
              # as DuckDB: whole months of a year, days of 30 to a month, and time of a day
              fraction = part * unit[0]
              if unit[0] >= 12
                months += fraction.round(:ties_away).to_i64
              else
                months += fraction.to_i64
                left = (fraction - fraction.trunc) * 30
                left = left.round(:ties_away) if unit[0] == 3
                days += left.to_i64
                left = part * unit[1] + left - left.trunc
                days += left.to_i64
                nanos += ((left - left.trunc) * 86_400_000_000).round.to_i64 * 1000
              end
              nanos += (part * unit[2] / 1000).to_i64 * 1000
            else
              return
            end
            rest = match.post_match
          end
          Arrow::IntervalMonthDayNano.new((sign * months).to_i32, (sign * days).to_i32, sign * nanos)
        rescue OverflowError
          nil
        end

        private def format_float(value : Float32 | Float64) : String
          return "nan" if value.nan?
          return value > 0 ? "inf" : "-inf" if value.infinite?
          mantissa, separator, exponent = value.to_s.partition('e')
          return mantissa if separator.empty?
          power = exponent.to_i
          # DuckDB writes numbers below 1e16 without an exponent
          return "#{mantissa[0...mantissa.index!('.')]}#{mantissa.partition('.')[2].ljust(15, '0').insert(15, '.')}".gsub(/\.\z/, ".0") if power == 15
          "#{mantissa.rchop(".0")}e#{power < 0 ? '-' : '+'}#{power.abs.to_s.rjust(2, '0')}"
        end

        private def format_decimal(value : Int128, type : Arrow::DataType) : String
          scale = type.decimal_scale.to_i
          # DuckDB writes `.5` if the type has no digits before the point
          whole = type.decimal_precision.to_i > scale ? 1 : 0
          digits = value.abs_unsigned.to_s.rjust(scale + whole, '0')
          digits = digits.insert(digits.size - scale, '.') if scale > 0
          value < 0 ? "-#{digits}" : digits
        end

        private def parse_decimal(text : String, type : Arrow::DataType) : Scalar
          Arrow::Decimal128Array.parse(text, type.decimal_precision.to_i, type.decimal_scale.to_i)
        rescue Arrow::Error | ArgumentError | OverflowError
          nil
        end

        private def format_date(value : Int32) : String
          return "infinity" if value == DATE_MAX
          return "-infinity" if value == -DATE_MAX
          String.build { |io| date(io, value.to_i64) && io << " (BC)" }
        end

        # Writes the date and returns `true` if it is before the common era.
        private def date(io : IO, days : Int64) : Bool
          year, month, day = civil(days)
          bc = year <= 0
          year = 1 - year if bc
          year.to_s(io, precision: 4)
          io << '-'
          month.to_s(io, precision: 2)
          io << '-'
          day.to_s(io, precision: 2)
          bc
        end

        private def format_timestamp(value : Int64, type : Arrow::DataType) : String
          return "infinity" if value == TS_MAX
          return "-infinity" if value == -TS_MAX
          per_second = ticks(type)
          seconds = value // per_second
          fraction = value % per_second
          String.build do |io|
            io << " (BC)" if date(io, seconds // 86_400)
            time = seconds % 86_400
            io << ' '
            (time // 3600).to_s(io, precision: 2)
            io << ':'
            (time % 3600 // 60).to_s(io, precision: 2)
            io << ':'
            (time % 60).to_s(io, precision: 2)
            if fraction > 0
              digits = fraction.to_s.rjust(per_second.to_s.size - 1, '0')
              io << '.' << digits.rstrip('0')
            end
            io << "+00" if type.timezone
          end
        end

        private def parse_date(text : String) : Scalar
          return DATE_MAX if text == "infinity"
          return -DATE_MAX if text == "-infinity"
          bc = text.ends_with?(" (BC)")
          text = text.rchop(" (BC)") if bc
          value = parse_days(text, bc)
          value.to_i32 if value && Int32::MIN <= value <= Int32::MAX
        end

        private def parse_days(text : String, bc : Bool) : Int64?
          parts = text.split('-')
          return unless parts.size == 3
          year, month, day = parts[0].to_i64?, parts[1].to_i32?, parts[2].to_i32?
          return unless year && month && day
          return unless 0 <= year <= 10_000_000 && 1 <= month <= 12 && 1 <= day <= 31
          year = 1 - year if bc
          result = days(year.to_i64, month, day)
          result if civil(result) == {year, month, day}
        end

        # Accepts `YYYY-MM-DD[ (BC)][ HH:MM[:SS[.f]]][offset]`, with `T` or a space in between.
        private def parse_timestamp(text : String, type : Arrow::DataType) : Scalar
          return TS_MAX if text == "infinity"
          return -TS_MAX if text == "-infinity"
          match = text.match(/\A(\d{4,7}-\d{1,2}-\d{1,2})( \(BC\))?(?:[ T](\d{1,2}):(\d{2})(?::(\d{2})(?:\.(\d{1,9}))?)?)?(?:Z|([+-])(\d{2})(?::?(\d{2})(?::?(\d{2}))?)?)?\z/)
          return unless match
          days = parse_days(match[1], !match[2]?.nil?)
          return unless days
          seconds = {match[3]?, match[4]?, match[5]?}.map { |part| part ? part.to_i64 : 0_i64 }
          return if seconds[0] > 24 || seconds[1] > 59 || seconds[2] > 60
          offset = {match[8]?, match[9]?, match[10]?}.map { |part| part ? part.to_i64 : 0_i64 }
          total = days.to_i128 * 86_400 + seconds[0] * 3600 + seconds[1] * 60 + seconds[2]
          shift = offset[0] * 3600 + offset[1] * 60 + offset[2]
          total += match[7]? == "-" ? shift : -shift
          per_second = ticks(type)
          nanos = (match[6]? || "").ljust(9, '0').to_i64
          value = total * per_second + nanos // (1_000_000_000 // per_second)
          value.to_i64 if Int64::MIN <= value <= Int64::MAX
        end
      end

      # Reads single values out of Arrow arrays.
      module Scalars
        extend self

        # Returns element `index` of `array`, or `nil` if it is null.
        def get(array : Arrow::ColumnArray, index : Int32) : Scalar
          case array
          when Arrow::ConstantArray then get(array.value, 0)
          when Arrow::Int8Array, Arrow::Int16Array, Arrow::Int32Array, Arrow::Int64Array,
               Arrow::UInt8Array, Arrow::UInt16Array, Arrow::UInt32Array, Arrow::UInt64Array,
               Arrow::Float32Array, Arrow::Float64Array, Arrow::BooleanArray,
               Arrow::Utf8ViewArray, Arrow::BinaryViewArray, Arrow::Decimal128Array, Arrow::Int256Array,
               Arrow::FixedSizeBinaryArray
            array.unsafe_fetch(index)
          when Arrow::IntervalArray   then array.month_day_nano_at(index)
          when Arrow::NullColumnArray then nil
          when Arrow::Float16Array    then array.null?(index) ? nil : array.values_ptr[index].to_f32
          when Arrow::StructArray
            return if array.null?(index)
            items(array.field_count) { |i| get(array.child(i), index) }
          when Arrow::MapArray
            return if array.null?(index)
            first, last = array.entry_range(index)
            keys, values = array.keys, array.values
            items(last - first) { |i| Datums.of(get(keys, first + i), get(values, first + i)) }
          when Arrow::ListArray, Arrow::ListViewArray, Arrow::FixedSizeListArray
            return if array.null?(index)
            first, last = array.value_range(index)
            values = array.values
            items(last - first) { |i| get(values, first + i) }
          when Arrow::DictionaryArray
            array.null?(index) ? nil : get(array.values, array.key_at(index))
          else
            raise Arrow::UnsupportedError.new("DuckLake columns of type #{array.data_type} are not supported")
          end
        end

        private def items(count : Int32, &) : Datums
          list = Array(Scalar).new(count)
          count.times { |i| list << (yield i).as(Scalar) }
          Datums.new(list)
        end

        # Total order used for merge keys and sorting: NaN is the largest number, as in DuckDB.
        def compare(a : Scalar, b : Scalar) : Int32
          case a
          when Datums
            return rank(a) <=> rank(b) unless b.is_a?(Datums)
            Math.min(a.size, b.size).times do |i|
              result = compare(a[i], b[i])
              return result unless result == 0
            end
            return a.size <=> b.size
          when Arrow::IntervalMonthDayNano
            return b.is_a?(Arrow::IntervalMonthDayNano) ? a <=> b : rank(a) <=> rank(b)
          when Arrow::Int256
            return a <=> b if b.is_a?(Arrow::Int256)
            return a <=> Arrow::Int256.new(b) if b.is_a?(Int::Primitive)
            return a.to_f64 <=> b.to_f64 || -1 if b.is_a?(Float32 | Float64)
            return rank(a) <=> rank(b)
          when Nil then return rank(a) <=> rank(b)
          else
            return -compare(b, a) if b.is_a?(Arrow::Int256)
            return rank(a) <=> rank(b) if b.is_a?(Datums | Arrow::IntervalMonthDayNano)
            if result = Arrow::Predicate.compare_values(a, b)
              return result
            end
          end
          rank(a) <=> rank(b)
        end

        # Returns a value that is equal for all scalars that compare as equal.
        def key(value : Scalar) : Scalar
          case value
          when Float32, Float64
            return Float64::NAN.to_s if value.nan?
            value == 0 ? 0.0 : value.to_f64
          when Datums then Datums.new(value.items.map { |item| key(item).as(Scalar) })
          when Arrow::IntervalMonthDayNano
            # 30 days are a month, and 24 hours a day
            nanos = (value.months.to_i128 * 30 + value.days) * 86_400_000_000_000 + value.nanoseconds
            nanos
          else value
          end
        end

        private def rank(value : Scalar) : Int32
          case value
          when Float32, Float64 then value.nan? ? 1 : 0
          when Nil              then 2
          else                       0
          end
        end
      end

      # :nodoc:
      #
      # Builds columns without values.
      class NullBuilder
        @length = 0

        def append_null : Nil
          @length += 1
        end

        def finish : Arrow::ColumnArray
          Arrow::NullColumnArray.new(@length)
        end

        def release : Nil
        end
      end

      # :nodoc:
      #
      # Builds structs, lists and maps out of `Datums`.
      class NestedBuilder
        @rows : Arrow::StructArrayBuilder | Arrow::ListArrayBuilder | Arrow::MapArrayBuilder
        @parts = [] of ScalarBuilder
        # Rows that were appended since the last failure.
        @released = false

        def initialize(@data_type : Arrow::DataType, capacity : Int32, pool : Arrow::MemoryPool)
          @rows = case @data_type.kind
                  when .struct? then Arrow::StructArrayBuilder.new(@data_type.child_fields.not_nil!.map(&.name), capacity, pool)
                  when .list?   then Arrow::ListArrayBuilder.new(capacity, pool)
                  else               Arrow::MapArrayBuilder.new(capacity, pool)
                  end
          begin
            @data_type.child_fields.not_nil!.each { |field| @parts << ScalarBuilder.new(field.data_type, capacity, pool) }
          rescue ex
            release
            raise ex
          end
        end

        def append_null : Nil
          @rows.append_null
          @parts.each(&.append(nil)) if @data_type.struct?
        end

        def append(value : Datums) : Nil
          case rows = @rows
          when Arrow::StructArrayBuilder
            raise TypeError.new("Cannot store #{value.size} values in a column of type #{@data_type}") unless value.size == @parts.size
            @parts.each_with_index { |part, i| part.append(value[i]) }
            rows.append
          when Arrow::ListArrayBuilder
            value.each { |item| @parts[0].append(item) }
            rows.append_list(value.size)
          when Arrow::MapArrayBuilder
            value.each do |entry|
              raise TypeError.new("Cannot store #{entry.inspect} in a column of type #{@data_type}") unless entry.is_a?(Datums) && entry.size == 2 && !entry[0].nil?
              @parts[0].append(entry[0])
              @parts[1].append(entry[1])
            end
            rows.append_map(value.size)
          end
        end

        def finish : Arrow::ColumnArray
          children = [] of Arrow::ColumnArray
          begin
            @parts.each { |part| children << part.finish }
            case rows = @rows
            in Arrow::StructArrayBuilder then rows.finish(children, @data_type)
            in Arrow::ListArrayBuilder   then rows.finish(children[0], @data_type)
            in Arrow::MapArrayBuilder
              fields = @data_type.child_fields.not_nil!
              entries = Arrow::StructArray.new(fields.map(&.name), children, children[0].length, nil, Arrow::DataType.struct_type(fields))
              children = [entries] of Arrow::ColumnArray
              rows.finish(entries, @data_type)
            end
          rescue ex
            children.each(&.release)
            raise ex
          end
        end

        def release : Nil
          return if @released
          @released = true
          @rows.release
          @parts.each(&.release)
        end
      end

      # Builds an Arrow array of a DuckLake column type out of single values.
      class ScalarBuilder
        @builder : Arrow::BooleanArrayBuilder | Arrow::PrimitiveArrayBuilder(Int8) | Arrow::PrimitiveArrayBuilder(Int16) |
                   Arrow::PrimitiveArrayBuilder(Int32) | Arrow::PrimitiveArrayBuilder(Int64) | Arrow::PrimitiveArrayBuilder(UInt8) |
                   Arrow::PrimitiveArrayBuilder(UInt16) | Arrow::PrimitiveArrayBuilder(UInt32) | Arrow::PrimitiveArrayBuilder(UInt64) |
                   Arrow::PrimitiveArrayBuilder(Float32) | Arrow::PrimitiveArrayBuilder(Float64) | Arrow::Utf8ViewArrayBuilder |
                   Arrow::BinaryViewArrayBuilder | Arrow::Decimal128ArrayBuilder | Arrow::PrimitiveArrayBuilder(Arrow::Int256) |
                   Arrow::FixedSizeBinaryArrayBuilder | Arrow::IntervalArrayBuilder | NestedBuilder | NullBuilder

        # Type of the array.
        getter data_type : Arrow::DataType

        def initialize(@data_type : Arrow::DataType, capacity : Int32, pool : Arrow::MemoryPool)
          @builder = case @data_type.kind
                     when .boolean?                      then Arrow::BooleanArrayBuilder.new(capacity, pool)
                     when .int8?                         then Arrow::PrimitiveArrayBuilder(Int8).new(capacity, pool)
                     when .int16?                        then Arrow::PrimitiveArrayBuilder(Int16).new(capacity, pool)
                     when .int32?, .date32?              then Arrow::PrimitiveArrayBuilder(Int32).new(capacity, pool, @data_type)
                     when .int64?, .timestamp?, .time64? then Arrow::PrimitiveArrayBuilder(Int64).new(capacity, pool, @data_type)
                     when .uint8?                        then Arrow::PrimitiveArrayBuilder(UInt8).new(capacity, pool)
                     when .uint16?                       then Arrow::PrimitiveArrayBuilder(UInt16).new(capacity, pool)
                     when .uint32?                       then Arrow::PrimitiveArrayBuilder(UInt32).new(capacity, pool)
                     when .uint64?                       then Arrow::PrimitiveArrayBuilder(UInt64).new(capacity, pool)
                     when .float32?                      then Arrow::PrimitiveArrayBuilder(Float32).new(capacity, pool)
                     when .float64?                      then Arrow::PrimitiveArrayBuilder(Float64).new(capacity, pool)
                     when .utf8_view?                    then Arrow::Utf8ViewArrayBuilder.new(capacity, pool)
                     when .binary_view?                  then Arrow::BinaryViewArrayBuilder.new(capacity, pool)
                     when .decimal128?                   then Arrow::Decimal128ArrayBuilder.new(@data_type, capacity, pool)
                     when .decimal256?                   then Arrow::PrimitiveArrayBuilder(Arrow::Int256).new(capacity, pool, @data_type)
                     when .fixed_size_binary?            then Arrow::FixedSizeBinaryArrayBuilder.new(@data_type.fixed_byte_width, capacity, pool)
                     when .interval?                     then Arrow::IntervalArrayBuilder.new(Arrow::IntervalUnit::MonthDayNano, capacity, pool)
                     when .struct?, .list?, .map?        then NestedBuilder.new(@data_type, capacity, pool)
                     when .null?                         then NullBuilder.new
                     else                                     raise Arrow::UnsupportedError.new("DuckLake columns of type #{@data_type} are not supported")
                     end
        end

        # Appends `value`, which must have the exact representation of the type.
        def append(value : Scalar) : Nil
          return @builder.append_null if value.nil?
          builder = @builder
          {% begin %}
            case {builder, value}
            {% for type in %w(Int8 Int16 Int32 Int64 UInt8 UInt16 UInt32 UInt64 Float32 Float64) %}
              when {Arrow::PrimitiveArrayBuilder({{type.id}}), {{type.id}}} then builder.append(value)
            {% end %}
            when {Arrow::BooleanArrayBuilder, Bool}      then builder.append(value)
            when {Arrow::Utf8ViewArrayBuilder, String}   then builder.append(value)
            when {Arrow::BinaryViewArrayBuilder, Bytes}  then builder.append(value)
            when {Arrow::Decimal128ArrayBuilder, Int128} then builder.append(value)
            when {Arrow::PrimitiveArrayBuilder(Arrow::Int256), Arrow::Int256}   then builder.append(value)
            when {Arrow::FixedSizeBinaryArrayBuilder, Bytes}                    then builder.append(value)
            when {Arrow::IntervalArrayBuilder, Arrow::IntervalMonthDayNano}     then builder.append_month_day_nano(value)
            when {NestedBuilder, Datums}                                        then builder.append(value)
            else                                              raise TypeError.new("Cannot store #{value.inspect} in a column of type #{@data_type}")
            end
          {% end %}
        end

        # Finishes the array.
        def finish : Arrow::ColumnArray
          @builder.finish
        end

        # Frees the memory of an unfinished array.
        def release : Nil
          @builder.release
        end

        # Builds an array from `values`.
        def self.build(type : Arrow::DataType, values : Indexable(Scalar), pool : Arrow::MemoryPool) : Arrow::ColumnArray
          builder = new(type, values.size, pool)
          begin
            values.each { |value| builder.append(value) }
            builder.finish
          rescue ex
            builder.release
            raise ex
          end
        end
      end
    end
  end
end
