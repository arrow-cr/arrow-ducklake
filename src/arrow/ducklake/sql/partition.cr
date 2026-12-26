module Arrow
  module DuckLake
    module SQL
      # Partition transforms of the DuckLake specification.
      module Transform
        extend self

        private TEMPORAL = {"year", "month", "day", "hour", "epoch_year", "epoch_month", "epoch_day", "epoch_hour"}
        private NULL_DIR = "__HIVE_DEFAULT_PARTITION__"

        # Checks that `transform` exists and applies to `column`.
        def validate!(transform : String, column : ColumnInfo) : Nil
          type = column.arrow_type
          if column.type == "null" || column.leaves.any?(&.type.in?("variant", "geometry"))
            raise Arrow::UnsupportedError.new("DuckLake tables cannot be partitioned by the column #{column.name.inspect} of type #{column.type}")
          end
          case
          when transform == "identity"
            return
          when count = bucket_count?(transform)
            raise ArgumentError.new("A bucket transform needs between 1 and #{Int32::MAX} buckets") unless 1 <= count <= Int32::MAX
            return
          when TEMPORAL.includes?(transform)
            hours = transform.ends_with?("hour")
            return if transform == "hour" && type.time?
            return if type.kind.timestamp? || type.kind.date32?
            raise ArgumentError.new("The partition transform #{transform.inspect} needs a date or timestamp column, not #{type}#{" with a time" if hours}")
          end
          raise Arrow::UnsupportedError.new("Unknown DuckLake partition transform #{transform.inspect}")
        end

        # Applies `transform` to `value` of `column`. Returns `nil` for `nil` and infinite dates.
        def apply(transform : String, value : Scalar, column : ColumnInfo) : Scalar
          return if value.nil?
          return value if transform == "identity"
          if count = bucket_count?(transform)
            return ((murmur3(hashed(value, column)) & 0x7fffffff_u32).to_i64 % count).to_i64
          end
          hour = hours_since_epoch(value, column.arrow_type)
          return if hour.nil?
          days = hour // 24
          return days if transform == "epoch_day"
          return hour if transform == "epoch_hour"
          return (hour == 24 && column.arrow_type.time? ? hour : hour % 24) if transform == "hour"
          year, month, day = Text.civil(days)
          case transform
          when "year"        then year
          when "month"       then month.to_i64
          when "day"         then day.to_i64
          when "epoch_year"  then year - 1970
          when "epoch_month" then (year - 1970) * 12 + month - 1
          else                    raise Arrow::UnsupportedError.new("Unknown DuckLake partition transform #{transform.inspect}")
          end
        end

        # Applies `transform` and returns the text stored in `ducklake_file_partition_value`.
        def text(transform : String, value : Scalar, column : ColumnInfo) : String?
          result = apply(transform, value, column)
          return if result.nil?
          transform == "identity" ? Text.format(result, column) : result.to_s
        end

        {% for name in %w(apply text) %}
          # :ditto:
          def {{name.id}}(transform : String, value : Scalar, type : Arrow::DataType)
            {{name.id}}(transform, value, ColumnInfo.new(0_i64, 0_i64, nil, "", ColumnTypes.from_arrow(type)))
          end
        {% end %}

        # Returns the hive directories of a file, such as `year=2024/city=Oslo/`.
        def directory(keys : Array(String), values : Array(String?)) : String
          String.build do |io|
            keys.each_with_index do |key, i|
              value = values[i]
              part = "#{URI.encode_path_segment(key)}=#{value ? URI.encode_path_segment(value) : NULL_DIR}"
              part = Digest::MD5.hexdigest(part) if part.bytesize > 255
              io << part << '/'
            end
          end
        end

        # Names of the hive keys for `fields`, where `names` are the column names.
        def key_names(fields : Array(PartitionField), names : Array(String)) : Array(String)
          used = Set(String).new
          fields.map_with_index do |field, i|
            prefix = field.transform == "identity" ? names[i] : field.transform.partition('(')[0]
            name = prefix
            if used.includes?(name.downcase)
              base = name = "#{prefix}_#{names[i]}"
              counter = 2
              while used.includes?(name.downcase)
                name = "#{base}_#{counter}"
                counter += 1
              end
            end
            used << name.downcase
            name
          end
        end

        # MurmurHash3 (x86, 32 bits, seed 0), as Iceberg uses it.
        def murmur3(data : Bytes) : UInt32
          hash = 0_u32
          blocks = data.size // 4
          blocks.times do |i|
            hash ^= scramble(IO::ByteFormat::LittleEndian.decode(UInt32, data[i * 4, 4]))
            hash = hash.rotate_left(13) &* 5 &+ 0xe6546b64_u32
          end
          tail = data[blocks * 4..]
          unless tail.empty?
            rest = 0_u32
            tail.each_with_index { |byte, i| rest |= byte.to_u32 << (8 * i) }
            hash ^= scramble(rest)
          end
          hash ^= data.size.to_u32!
          hash ^= hash >> 16
          hash = hash &* 0x85ebca6b_u32
          hash ^= hash >> 13
          hash = hash &* 0xc2b2ae35_u32
          hash ^ (hash >> 16)
        end

        private def scramble(value : UInt32) : UInt32
          (value &* 0xcc9e2d51_u32).rotate_left(15) &* 0x1b873593_u32
        end

        private def bucket_count?(transform : String) : Int64?
          transform.match(/\Abucket\((\d{1,18})\)\z/).try(&.[1].to_i64)
        end

        private def hashed(value : Scalar, column : ColumnInfo) : Bytes
          # DuckDB hashes the number that it stores for times in UTC
          return little_endian((value << 24) | 57_599) if column.type == "timetz" && value.is_a?(Int64)
          type = column.arrow_type
          case value
          when String                    then value.to_slice
          when Bytes                     then column.type == "uuid" ? Text.format(value, column).to_slice : value
          when Bool                      then little_endian(value ? 1_i64 : 0_i64)
          when Int8, Int16, Int32, Int64 then little_endian(value.to_i64)
          when Float32, Float64          then little_endian(value == 0 ? 0.0 : value.to_f64)
          when Int128
            type.decimal_precision <= 18 ? little_endian(value.to_i64) : Text.format(value, column).to_slice
          else Text.format(value, column).to_slice
          end
        end

        private def little_endian(value : Int64 | Float64) : Bytes
          bytes = Bytes.new(8)
          IO::ByteFormat::LittleEndian.encode(value, bytes)
          bytes
        end

        private def hours_since_epoch(value : Scalar, type : Arrow::DataType) : Int64?
          case value
          when Int32 then value.to_i64 * 24 unless value == Text::DATE_MAX || value == -Text::DATE_MAX
          when Int64 then value // (Text.ticks(type) * 3600) unless value == Text::TS_MAX || value == -Text::TS_MAX
          end
        end

        # :nodoc:
        #
        # Text of bytes, with `\\xAB` for those that are not plain characters.
        def blob_text(bytes : Bytes) : String
          String.build do |io|
            bytes.each do |byte|
              char = byte.unsafe_chr
              if 32 <= byte < 127 && !char.in?('\\', '\'', '"')
                io << char
              else
                io << "\\x"
                byte.to_s(io, 16, precision: 2, upcase: true)
              end
            end
          end
        end
      end
    end
  end
end
