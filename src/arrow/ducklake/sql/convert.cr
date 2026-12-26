module Arrow
  module DuckLake
    module SQL
      # Converts values between DuckLake column types, following DuckDB's casts.
      module Convert
        extend self

        # Returns `true` if every value of `from` can be converted to `to` without loss.
        def lossless?(from : Arrow::DataType, to : Arrow::DataType) : Bool
          return true if from == to
          return lossless?(from.dict_value_type, to) if from.dictionary?
          return false if from.nested? || to.nested?
          return true if to.kind.utf8_view?
          return from.fixed_size_binary? if to.kind.binary_view?
          return false if from.kind.utf8_view? || from.kind.binary_view? || from.fixed_size_binary? || to.fixed_size_binary?
          return from.integer? || (from.decimal? && from.decimal_scale == 0) if to.decimal256?
          if from.integer? || from.boolean?
            low, high = integer_range(from)
            if to.integer?
              to_low, to_high = integer_range(to)
              return !from.boolean? && to_low <= low && high <= to_high
            end
            return false if from.boolean?
            # DuckDB widens every integer to FLOAT and DOUBLE
            return true if to.float?
            return to.decimal128? && digits(high) <= to.decimal_precision.to_i - to.decimal_scale.to_i
          end
          case
          when from.decimal?
            return true if to.float?
            to.decimal128? && to.decimal_scale >= from.decimal_scale &&
              to.decimal_precision.to_i - to.decimal_scale.to_i >= from.decimal_precision.to_i - from.decimal_scale.to_i
          when from.float?
            to.kind.float64? || (from.kind.float16? && to.kind.float32?)
          when from.interval?
            to.interval?
          when from.time?
            to.kind.time64? && Text.ticks(to) >= Text.ticks(from)
          when from.kind.date64?
            to.kind.timestamp? && Text.ticks(to) >= 1000
          when from.kind.date32?
            to.kind.timestamp?
          when from.kind.timestamp?
            to.kind.timestamp? && Text.ticks(to) >= Text.ticks(from)
          else false
          end
        end

        # Returns `true` if values of `from` can be stored in a column of type `to` and stay the same:
        # a wider integer, float or decimal, or a finer timestamp.
        def widening?(from : Arrow::DataType, to : Arrow::DataType) : Bool
          return widening?(from.dict_value_type, to) if from.dictionary?
          return true if from.null?
          return widening_parts?(from, to) if to.nested?
          return false unless lossless?(from, to)
          return from.kind.utf8_view? if to.kind.utf8_view?
          return from.float? if to.float?
          return from.timezone.nil? == to.timezone.nil? if from.kind.timestamp?
          !(from.date? && to.timezone)
        end

        # Fields that only `to` has become null or their default.
        private def widening_parts?(from : Arrow::DataType, to : Arrow::DataType) : Bool
          case
          when to.list? then from.list_like? && widening?(from.list_element_type, to.list_element_type)
          when to.map?  then from.map? && widening?(from.map_key_type, to.map_key_type) && widening?(from.map_value_type, to.map_value_type)
          when to.struct? && from.struct?
            fields = to.child_fields.not_nil!
            used = Set(Int32).new
            from.child_fields.not_nil!.all? do |field|
              index = Reshape.index(fields, field.name)
              next field.name == "typed_value" && to == ColumnTypes::VARIANT unless index
              used.add?(index) && widening?(field.data_type, fields[index].data_type)
            end
          else false
          end
        end

        # Converts `value` of type `from` to type `to`. Raises `Arrow::Error` if it does not fit.
        def scalar(value : Scalar, from : Arrow::DataType, to : Arrow::DataType) : Scalar
          return value if value.nil? || same?(from, to)
          return scalar(value, from.dict_value_type, to) if from.dictionary?
          value = unscaled(value) if from.decimal?
          case to.kind
          when .utf8_view?
            (value.is_a?(Bytes) && !from.fixed_size_binary?) || value.is_a?(Datums) ? unsupported(from, to) : Text.format(value, from)
          when .boolean?
            case value
            when Bool   then value
            when String then parse(value, from, to)
            when Number then value != 0
            else             unsupported(from, to)
            end
          when .timestamp?
            timestamp(value, from, to)
          when .date32?
            case value
            when String then parse(value, from, to)
            when Int64  then from.kind.timestamp? ? date(value, from) : unsupported(from, to)
            else             unsupported(from, to)
            end
          when .decimal128?
            decimal(value, from, to)
          when .decimal256?
            integer(value, from, to)
          when .time64?
            case value
            when String then parse(value, from, to)
            when Int32, Int64
              return unsupported(from, to) unless from.time?
              source, target = Text.ticks(from), Text.ticks(to)
              target >= source ? value.to_i64 * (target // source) : value.to_i64 // (source // target)
            else unsupported(from, to)
            end
          when .interval?
            case value
            when Arrow::IntervalMonthDayNano then value
            when String                      then parse(value, from, to)
            else                                  unsupported(from, to)
            end
          when .fixed_size_binary?
            value.is_a?(String) ? parse(value, from, to) : unsupported(from, to)
          when .binary_view?
            value.is_a?(Bytes) && from.fixed_size_binary? ? value : unsupported(from, to)
          when .null?, .struct?, .list?, .map?
            unsupported(from, to)
          else
            number(value, from, to)
          end
        rescue ex : OverflowError
          raise Arrow::Error.new("#{Text.format(value, from)} does not fit #{to}")
        end

        # Converts `array` to type `to`. Takes over the reference of the caller.
        def array(array : Arrow::ColumnArray, to : Arrow::DataType, pool : Arrow::MemoryPool) : Arrow::ColumnArray
          from = array.data_type
          return array if from == to
          begin
            builder = ScalarBuilder.new(to, array.length, pool)
            begin
              array.length.times { |i| builder.append(scalar(Scalars.get(array, i), from, to)) }
              builder.finish
            rescue ex
              builder.release
              raise ex
            end
          ensure
            array.release
          end
        end

        private def same?(from : Arrow::DataType, to : Arrow::DataType) : Bool
          from == to || (from.kind.timestamp? && to.kind.timestamp? && from.time_unit == to.time_unit)
        end

        # The unscaled integers of decimals have the width of their array.
        private def unscaled(value : Scalar) : Scalar
          case value
          when Int32, Int64  then value.to_i128
          when Arrow::Int256 then SQL.predicate_value(value) || value
          else                    value
          end
        end

        private def integer(value : Scalar, from : Arrow::DataType, to : Arrow::DataType) : Scalar
          result = case value
                   when Arrow::Int256 then from.decimal_scale == 0 ? value : unsupported(from, to)
                   when String        then return parse(value, from, to)
                   when Int128        then Arrow::Int256.new(round_div(value, 10_i128 ** from.decimal_scale.to_i))
                   when Float32, Float64
                     rounded = value.to_f64.round(:ties_even)
                     raise OverflowError.new unless rounded.finite?
                     size = Arrow::Int256.new(rounded.abs.to_u128)
                     rounded < 0 ? -size : size
                   when Bool then Arrow::Int256.new(value ? 1 : 0)
                   when Int  then from.temporal? ? unsupported(from, to) : Arrow::Int256.new(value)
                   else           unsupported(from, to)
                   end
          result
        end

        private def unsupported(from : Arrow::DataType, to : Arrow::DataType) : NoReturn
          raise Arrow::UnsupportedError.new("Cannot convert #{from} to #{to}")
        end

        private def parse(text : String, from : Arrow::DataType, to : Arrow::DataType) : Scalar
          result = Text.parse?(text.strip, to)
          raise Arrow::Error.new("Cannot convert #{text.inspect} to #{to}") if result.nil?
          result
        end

        private def integer_range(type : Arrow::DataType) : {Int128, Int128}
          case type.kind
          when .boolean? then {0_i128, 1_i128}
          when .int8?    then {Int8::MIN.to_i128, Int8::MAX.to_i128}
          when .int16?   then {Int16::MIN.to_i128, Int16::MAX.to_i128}
          when .int32?   then {Int32::MIN.to_i128, Int32::MAX.to_i128}
          when .int64?   then {Int64::MIN.to_i128, Int64::MAX.to_i128}
          when .uint8?   then {0_i128, UInt8::MAX.to_i128}
          when .uint16?  then {0_i128, UInt16::MAX.to_i128}
          when .uint32?  then {0_i128, UInt32::MAX.to_i128}
          else                {0_i128, UInt64::MAX.to_i128}
          end
        end

        private def digits(value : Int128) : Int32
          value.to_s.size
        end

        private def timestamp(value : Scalar, from : Arrow::DataType, to : Arrow::DataType) : Scalar
          per_second = Text.ticks(to)
          case value
          when String then parse(value, from, to)
          when Int32
            return unsupported(from, to) unless from.kind.date32?
            return Text::TS_MAX if value == Text::DATE_MAX
            return -Text::TS_MAX if value == -Text::DATE_MAX
            value.to_i64 * 86_400 * per_second
          when Int64
            return value * (per_second // 1000) if from.kind.date64? && per_second >= 1000
            return unsupported(from, to) unless from.kind.timestamp?
            return value if value == Text::TS_MAX || value == -Text::TS_MAX
            source = Text.ticks(from)
            per_second >= source ? value * (per_second // source) : value // (source // per_second)
          else unsupported(from, to)
          end
        end

        private def date(value : Int64, from : Arrow::DataType) : Scalar
          return Text::DATE_MAX if value == Text::TS_MAX
          return -Text::DATE_MAX if value == -Text::TS_MAX
          (value // (Text.ticks(from) * 86_400)).to_i32
        end

        private def decimal(value : Scalar, from : Arrow::DataType, to : Arrow::DataType) : Scalar
          return parse(value, from, to) if value.is_a?(String)
          scale = to.decimal_scale.to_i
          limit = 10_i128 ** to.decimal_precision.to_i
          result = case value
                   when Int128
                     change = scale - from.decimal_scale.to_i
                     change >= 0 ? value * 10_i128 ** change : round_div(value, 10_i128 ** -change)
                   when Bool then (value ? 1_i128 : 0_i128) * 10_i128 ** scale
                   when Float32, Float64
                     raise OverflowError.new unless value.finite?
                     (value.to_f64 * 10.0 ** scale).round(:ties_away).to_i128
                   when Int then from.temporal? ? unsupported(from, to) : value.to_i128 * 10_i128 ** scale
                   else          return unsupported(from, to)
                   end
          raise OverflowError.new unless -limit < result < limit
          result
        end

        private def round_div(value : Int128, divisor : Int128) : Int128
          half = divisor // 2
          value >= 0 ? (value + half).tdiv(divisor) : (value - half).tdiv(divisor)
        end

        private def number(value : Scalar, from : Arrow::DataType, to : Arrow::DataType) : Scalar
          case value
          when String then return parse(value, from, to)
          when Bytes  then return unsupported(from, to)
          when Bool   then value = value ? 1_u8 : 0_u8
          when Arrow::Int256
            return to.kind.float32? ? value.to_f64.to_f32 : value.to_f64 if to.float?
            value = value.to_i128
          when Int128
            if to.float?
              text = Text.format(value, from)
              return to.kind.float32? ? text.to_f32 : text.to_f64
            end
            value = round_div(value, 10_i128 ** from.decimal_scale.to_i)
          when Float32, Float64
            unless to.float?
              raise OverflowError.new unless value.finite?
              value = value.round(:ties_even)
            end
          when Int32, Int64 then return unsupported(from, to) if from.temporal?
          end
          return unsupported(from, to) unless value.is_a?(Number)
          case to.kind
          when .int8?    then value.to_i8
          when .int16?   then value.to_i16
          when .int32?   then value.to_i32
          when .int64?   then value.to_i64
          when .uint8?   then value.to_u8
          when .uint16?  then value.to_u16
          when .uint32?  then value.to_u32
          when .uint64?  then value.to_u64
          when .float32? then value.to_f32
          when .float64? then value.to_f64
          else                unsupported(from, to)
          end
        end
      end

      # :nodoc:
      #
      # Gives arrays the form of table columns, also those of nested types: fields are picked,
      # ordered, renamed and filled in, and values converted.
      module Reshape
        extend self

        # Returns the index of the field named `name`, preferring an exact match.
        def index(fields : Array(Arrow::Field), name : String) : Int32?
          fields.index { |field| field.name == name } || fields.index { |field| field.name.compare(name, case_insensitive: true) == 0 }
        end

        # Tells where the values of `column` are in an array of `type` whose fields have the names
        # of the table. Missing fields get their default for new rows.
        def by_name(name : String, type : Arrow::DataType, column : ColumnInfo) : FileReader::Present
          parts = [] of FileReader::Source
          case
          when column.type == "struct" && type.struct?
            fields = type.child_fields.not_nil!
            column.children.each do |child|
              if found = index(fields, child.name)
                parts << by_name(fields[found].name, fields[found].data_type, child).at(found)
              else
                parts << FileReader::Constant.new(child.literal_default)
              end
            end
          when column.type == "list" && type.list_like?
            parts << by_name(type.list_element_name, type.list_element_type, column.children[0])
          when column.type == "map" && type.map?
            parts << by_name(type.map_key_name, type.map_key_type, column.children[0]) << by_name(type.map_value_name, type.map_value_type, column.children[1])
          end
          FileReader::Present.new(name, type, parts)
        end

        # Returns the value of `column` in rows from before it existed.
        def initial(column : ColumnInfo) : Scalar
          text = column.initial_default
          Text.parse(text, column) unless text.nil? || (text == "NULL" && column.type != "varchar")
        end

        # Tells where the values of `column` are in an array of `stored`, an earlier version of it.
        def by_id(stored : ColumnInfo, column : ColumnInfo) : FileReader::Present
          parts = [] of FileReader::Source
          column.children.each do |child|
            if found = stored.children.index { |old| old.column_id == child.column_id }
              parts << by_id(stored.children[found], child).at(found)
            else
              parts << FileReader::Constant.new(initial(child))
            end
          end
          FileReader::Present.new(stored.name, stored.arrow_type, parts)
        end

        # Returns `array` as values of `column`. The caller keeps its reference to `array`.
        def array(array : Arrow::ColumnArray, source : FileReader::Present, column : ColumnInfo, pool : Arrow::MemoryPool) : Arrow::ColumnArray
          build(array, source, column, column.arrow_type, pool)
        end

        private def build(array : Arrow::ColumnArray, source : FileReader::Present, column : ColumnInfo, to : Arrow::DataType, pool : Arrow::MemoryPool) : Arrow::ColumnArray
          return SQL.constant(nil, to, array.length, pool) if array.is_a?(Arrow::NullColumnArray)
          return array.retain if array.data_type == to && source.identity?
          return variant(array, to, pool) if column.type == "variant"
          return Convert.array(array.retain, to, pool) unless column.nested?
          plain = case array
                  when Arrow::ListViewArray      then plain_list(array, pool)
                  when Arrow::FixedSizeListArray then plain_list(array, pool)
                  end
          if plain
            begin
              return build(plain.as(Arrow::ColumnArray), source, column, to, pool)
            ensure
              plain.release
            end
          end
          Arrow::Handles.collect do |handles|
            validity = handles.add(array.validity.try(&.retain))
            case array
            when Arrow::StructArray
              fields = to.child_fields.not_nil!
              children = column.children.map_with_index do |child, i|
                part = source.parts[i]
                made = part.is_a?(FileReader::Present) ? build(array.child(part.index), part, child, fields[i].data_type, pool) : SQL.constant(part.value, fields[i].data_type, array.length, pool)
                handles.add(made).as(Arrow::ColumnArray)
              end
              Arrow::StructArray.new(fields.map(&.name), children, array.length, validity, to)
            when Arrow::ListArray
              values = handles.add(element(array.values, source, column, to, 0, pool))
              Arrow::ListArray.new(handles.add(array.offsets.retain), values, array.length, validity, array.offset, to)
            when Arrow::MapArray
              children = [handles.add(element(array.keys, source, column, to, 0, pool)), handles.add(element(array.values, source, column, to, 1, pool))] of Arrow::ColumnArray
              fields = to.child_fields.not_nil!
              entries = handles.add(Arrow::StructArray.new(fields.map(&.name), children, children[0].length, nil, Arrow::DataType.struct_type(fields)))
              Arrow::MapArray.new(handles.add(array.offsets.retain), entries, array.length, validity, array.offset, to)
            else
              raise Arrow::UnsupportedError.new("Cannot convert #{array.data_type} to #{to}")
            end
          end
        end

        # Returns `array` with leaf values converted to those of `to`, which has the same fields.
        # The caller keeps its reference to `array`.
        def to_type(array : Arrow::ColumnArray, to : Arrow::DataType, pool : Arrow::MemoryPool) : Arrow::ColumnArray
          return array.retain if array.data_type.equals_with_metadata?(to)
          return Convert.array(array.retain, to, pool) unless to.nested?
          Arrow::Handles.collect do |handles|
            validity = handles.add(array.validity.try(&.retain))
            fields = to.child_fields.not_nil!
            case array
            when Arrow::StructArray
              children = fields.map_with_index { |field, i| handles.add(to_type(array.child(i), field.data_type, pool)).as(Arrow::ColumnArray) }
              Arrow::StructArray.new(fields.map(&.name), children, array.length, validity, to)
            when Arrow::ListArray
              Arrow::ListArray.new(handles.add(array.offsets.retain), handles.add(to_type(array.values, fields[0].data_type, pool)), array.length, validity, array.offset, to)
            when Arrow::MapArray
              children = [handles.add(to_type(array.keys, fields[0].data_type, pool)), handles.add(to_type(array.values, fields[1].data_type, pool))] of Arrow::ColumnArray
              entries = handles.add(Arrow::StructArray.new(fields.map(&.name), children, children[0].length, nil, Arrow::DataType.struct_type(fields)))
              Arrow::MapArray.new(handles.add(array.offsets.retain), entries, array.length, validity, array.offset, to)
            else
              raise Arrow::UnsupportedError.new("Cannot convert #{array.data_type} to #{to}")
            end
          end
        end

        private def element(array : Arrow::ColumnArray, source : FileReader::Present, column : ColumnInfo, to : Arrow::DataType, i : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
          part = source.parts[i].as?(FileReader::Present) || raise Arrow::UnsupportedError.new("Cannot convert #{array.data_type} to #{to.child_field(i).data_type}")
          build(array, part, column.children[i], to.child_field(i).data_type, pool)
        end

        # Lists of other layouts as one with offsets.
        private def plain_list(array, pool : Arrow::MemoryPool) : Arrow::ColumnArray
          type = Arrow::DataType.list(array.data_type.child_field)
          builder = Arrow::ListArrayBuilder.new(array.length, pool)
          begin
            rows = [] of UInt32
            array.length.times do |i|
              next builder.append_null if array.null?(i)
              first, last = array.value_range(i)
              (first...last).each { |row| rows << row.to_u32 }
              builder.append_list(last - first)
            end
            selection = Arrow::SelectionVector.from_indices(rows, pool: pool)
            values = begin
              Arrow::Kernels.take(array.values, selection, pool)
            ensure
              selection.release
            end
            begin
              builder.finish(values, type)
            rescue ex
              values.release
              raise ex
            end
          ensure
            builder.release
          end
        end

        # Variants come in the order of the Parquet format, and can be shredded.
        private def variant(array : Arrow::ColumnArray, to : Arrow::DataType, pool : Arrow::MemoryPool) : Arrow::ColumnArray
          raise Arrow::UnsupportedError.new("Cannot convert #{array.data_type} to a Variant") unless array.is_a?(Arrow::StructArray)
          names = array.data_type.struct_fields.map(&.[0])
          return unshredded(array, to, pool) if names.includes?("typed_value")
          Arrow::Handles.collect do |handles|
            children = {"metadata", "value"}.map do |name|
              index = names.index(name) || raise Arrow::UnsupportedError.new("Cannot convert #{array.data_type} to a Variant")
              handles.add(Convert.array(array.child(index).retain, Arrow::DataType.binary_view, pool)).as(Arrow::ColumnArray)
            end
            Arrow::StructArray.new(["metadata", "value"], children.to_a, array.length, handles.add(array.validity.try(&.retain)), to)
          end
        end

        # Returns the storage of a shredded Variant column with all values in binary form.
        def unshredded(array : Arrow::StructArray, to : Arrow::DataType, pool : Arrow::MemoryPool) : Arrow::ColumnArray
          column = Arrow::Variant::VariantColumn.over(array)
          begin
            plain = column.unshred(pool)
            begin
              variant(plain.storage, to, pool)
            ensure
              plain.release
            end
          ensure
            column.release
          end
        end
      end
    end
  end
end
