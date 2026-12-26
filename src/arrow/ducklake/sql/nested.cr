module Arrow
  module DuckLake
    module SQL
      module Text
        # Formats `value` of `column`, whose type can be a nested one.
        def format(value : Scalar, column : ColumnInfo) : String
          case column.type
          when "struct", "list", "map" then String.build { |io| write_nested(io, value, column) }
          when "timetz"                then "#{format(value, column.arrow_type)}+00"
          when "variant"               then blob(VariantBytes.join(value))
          when "blob"                  then value.is_a?(Bytes) ? blob(value) : format(value, column.arrow_type)
          else                              format(value, column.arrow_type)
          end
        end

        # Parses text of `column`. Returns `nil` if it is not a valid value.
        def parse?(text : String, column : ColumnInfo) : Scalar
          return unless text.valid_encoding?
          case column.type
          when "struct", "list", "map" then NestedParser.new(text, column).parse?
          when "variant"               then VariantBytes.split?(bytes(text))
          when "blob"                  then bytes(text)
          when "int128", "uint128"
            parse?(text, column.arrow_type).try { |value| value if column.fits?(value) }
          else parse?(text, column.arrow_type)
          end
        end

        # :ditto:
        #
        # Raises `DuckLakeError` instead of returning `nil`.
        def parse(text : String, column : ColumnInfo) : Scalar
          value = parse?(text, column)
          raise DuckLakeError.new("Corrupt DuckLake catalog: #{text.inspect} is not a value of type #{column.type}") if value.nil?
          value
        end

        private def blob(value : Bytes) : String
          Transform.blob_text(value)
        end

        # Reads bytes in which `\xAB` stands for one that is not plain text.
        def bytes(text : String) : Bytes
          source = text.to_slice
          io = IO::Memory.new(source.size)
          index = 0
          while index < source.size
            if source[index] == '\\'.ord && index + 3 < source.size && source[index + 1] == 'x'.ord && source[index + 2, 2].all?(&.unsafe_chr.hex?) && (value = String.new(source[index + 2, 2]).to_u8?(16))
              io.write_byte(value)
              index += 4
            else
              io.write_byte(source[index])
              index += 1
            end
          end
          io.to_slice
        end

        private def write_nested(io : IO, value : Scalar, column : ColumnInfo) : Nil
          return io << "NULL" if value.nil?
          children = column.children
          case column.type
          when "struct", "list", "map"
            raise TypeError.new("#{value.inspect} is not a value of type #{column.type}") unless value.is_a?(Datums)
            case column.type
            when "list"
              io << '['
              value.join(io, ", ") { |item| write_nested(io, item, children[0]) }
              io << ']'
            when "map"
              io << '{'
              value.join(io, ", ") do |entry|
                entry = entry.as(Datums)
                write_nested(io, entry[0], children[0])
                io << '='
                write_nested(io, entry[1], children[1])
              end
              io << '}'
            else
              io << '{'
              children.each_with_index do |child, i|
                io << ", " if i > 0
                quote(io, child.name)
                io << ": "
                write_nested(io, value[i], child)
              end
              io << '}'
            end
          else
            text = format(value, column)
            plain?(text) ? (io << text) : quote(io, text)
          end
        end

        private def plain?(text : String) : Bool
          return false if text.empty? || text[0].whitespace? || text[-1].whitespace? || text.compare("NULL", case_insensitive: true) == 0
          text.each_byte { |byte| return false if byte.unsafe_chr.in?('\'', '"', '\\', ',', '(', ')', '[', ']', '{', '}', ':', '=') }
          true
        end

        private def quote(io : IO, text : String) : Nil
          io << '\''
          text.each_char do |char|
            io << '\\' if char.in?('\'', '\\')
            io << char
          end
          io << '\''
        end
      end

      # :nodoc:
      #
      # Reads the text of lists, structs and maps, such as `[1, NULL]`, `{'a': 1}` and `{k=1}`.
      class NestedParser
        def initialize(@text : String, @column : ColumnInfo)
          @bytes = @text.to_slice
          @position = 0
        end

        def parse? : Scalar
          value = nested(@column)
          skip_spaces
          value if @position == @bytes.size
        rescue Invalid
          nil
        end

        private class Invalid < Exception
        end

        private def nested(column : ColumnInfo) : Scalar
          skip_spaces
          case column.type
          when "list"   then Datums.new(items('[', ']') { value(column.children[0], ',', ']') })
          when "map"    then Datums.new(items('{', '}') { entry(column) })
          when "struct" then struct_value(column)
          else               raise Invalid.new
          end
        end

        private def entry(column : ColumnInfo) : Scalar
          key = value(column.children[0], '=', '=')
          raise Invalid.new if key.nil?
          expect('=')
          Datums.of(key, value(column.children[1], ',', '}'))
        end

        private def struct_value(column : ColumnInfo) : Scalar
          fields = Array(Scalar).new(column.children.size, nil)
          items('{', '}') do
            name = quoted? || until_delimiter(':', ':').strip
            expect(':')
            index = column.children.index { |child| child.name == name } || column.children.index { |child| child.name.compare(name, case_insensitive: true) == 0 }
            raise Invalid.new unless index
            fields[index] = value(column.children[index], ',', '}')
            nil.as(Scalar)
          end
          Datums.new(fields)
        end

        private def items(first : Char, last : Char, & : -> Scalar) : Array(Scalar)
          expect(first)
          result = [] of Scalar
          skip_spaces
          return result if accept(last)
          loop do
            result << yield
            skip_spaces
            return result if accept(last)
            expect(',')
          end
        end

        private def value(column : ColumnInfo, separator : Char, last : Char) : Scalar
          skip_spaces
          start = @position
          text = quoted?
          skip_spaces
          if text && !(peek.nil? || at?(separator) || at?(last))
            # a value that only begins with a quote
            text = nil
            @position = start
          end
          unless text
            if column.nested? && (at?('[') || at?('{'))
              return nested(column)
            end
            text = until_delimiter(separator, last).strip
            return if text.compare("NULL", case_insensitive: true) == 0
          end
          return NestedParser.new(text, column).parse? || raise Invalid.new if column.nested?
          result = Text.parse?(text, column)
          raise Invalid.new if result.nil?
          result
        end

        # Reads a value in quotes, in which a backslash precedes special characters.
        private def quoted? : String?
          skip_spaces
          quote = peek
          return unless quote == '\'' || quote == '"'
          @position += 1
          String.build do |io|
            loop do
              byte = @bytes[@position]? || raise Invalid.new
              @position += 1
              break if byte.unsafe_chr == quote
              if byte.unsafe_chr == '\\'
                byte = @bytes[@position]? || raise Invalid.new
                @position += 1
              end
              io.write_byte(byte)
            end
          end
        end

        # Reads up to `separator` or `last`, leaving out those in brackets and quotes, as in JSON.
        private def until_delimiter(separator : Char, last : Char) : String
          start = @position
          depth = 0
          while char = peek
            break if depth == 0 && (char == separator || char == last)
            case char
            when '[', '{' then depth += 1
            when ']', '}' then depth -= 1
            when '"'
              @position += 1
              while (inner = peek) && inner != '"'
                @position += inner == '\\' ? 2 : 1
              end
            end
            raise Invalid.new if depth < 0
            @position += 1
          end
          raise Invalid.new if @position > @bytes.size
          String.new(@bytes[start...@position])
        end

        private def peek : Char?
          @bytes[@position]?.try(&.unsafe_chr)
        end

        private def at?(char : Char) : Bool
          peek == char
        end

        private def accept(char : Char) : Bool
          return false unless at?(char)
          @position += 1
          true
        end

        private def expect(char : Char) : Nil
          skip_spaces
          raise Invalid.new unless accept(char)
        end

        private def skip_spaces : Nil
          while (char = peek) && char.ascii_whitespace?
            @position += 1
          end
        end
      end

      # :nodoc:
      #
      # The binary form of a Variant in the catalog database: its metadata followed by its value.
      module VariantBytes
        extend self

        def join(value : Scalar) : Bytes
          raise TypeError.new("#{value.inspect} is not a Variant") unless value.is_a?(Datums)
          metadata, data = value[0].as(Bytes), value[1].as(Bytes)
          result = Bytes.new(metadata.size + data.size)
          metadata.copy_to(result)
          data.copy_to(result + metadata.size)
          result
        end

        # Returns `nil` if `bytes` is not a Variant.
        def split?(bytes : Bytes) : Datums?
          return if bytes.size < 4
          width = ((bytes[0] >> 6) & 3).to_i64 + 1
          return unless bytes[0] & 15 == 1
          count = number(bytes, 1, width) || return
          last = number(bytes, 1_i64 + width * (count + 1), width) || return
          size = 1_i64 + width * (count + 2) + last
          return unless size < bytes.size
          Datums.of(bytes[0, size.to_i], bytes[size.to_i..])
        end

        private def number(bytes : Bytes, position : Int64 | Int32, width : Int64) : Int64?
          return if position + width > bytes.size
          (0...width).sum(0_i64) { |i| bytes[position + i].to_i64 << (8 * i) }
        end
      end

      # :nodoc:
      #
      # Walks through the values of nested columns.
      module Leaves
        extend self

        # Yields each column without fields or elements in `column`, its array, the rows of it that
        # have a slot in a Parquet file if those are not all, and the number of slots that
        # are null because of a null or empty parent.
        def each(column : ColumnInfo, array : Arrow::ColumnArray, &block : ColumnInfo, Arrow::ColumnArray, Array(Int32)?, Int64 ->) : Nil
          visit(column, array, nil, 0_i64, &block)
        end

        private def visit(column : ColumnInfo, array : Arrow::ColumnArray, rows : Array(Int32)?, missing : Int64, &block : ColumnInfo, Arrow::ColumnArray, Array(Int32)?, Int64 ->) : Nil
          return block.call(column, array, rows, missing) unless column.nested?
          case array
          when Arrow::StructArray
            if array.null_count > 0
              live = nonempty(array, rows) { true }
              missing += (rows.try(&.size) || array.length) - live.size
              rows = live
            end
            column.children.each_with_index { |child, i| visit(child, array.child(i), rows, missing, &block) }
          when Arrow::ListArray
            live = nonempty(array, rows) { |row| array.list_length(row) > 0 }
            missing += (rows.try(&.size) || array.length) - live.size
            visit(column.children[0], array.values, elements(live) { |row| array.value_range(row) }, missing, &block)
          when Arrow::MapArray
            live = nonempty(array, rows) { |row| array.map_length(row) > 0 }
            missing += (rows.try(&.size) || array.length) - live.size
            inner = elements(live) { |row| array.entry_range(row) }
            visit(column.children[0], array.keys, inner, missing, &block)
            visit(column.children[1], array.values, inner, missing, &block)
          when Arrow::NullColumnArray
            column.leaves.each { |leaf| block.call(leaf, array, rows, missing) }
          else
            raise Arrow::UnsupportedError.new("DuckLake columns of type #{array.data_type} are not supported")
          end
        end

        private def nonempty(array : Arrow::ColumnArray, rows : Array(Int32)?, & : Int32 -> Bool) : Array(Int32)
          live = [] of Int32
          if rows
            rows.each { |row| live << row if !array.null?(row) && yield row }
          else
            array.length.times { |row| live << row if !array.null?(row) && yield row }
          end
          live
        end

        private def elements(rows : Array(Int32), & : Int32 -> {Int32, Int32}) : Array(Int32)
          result = [] of Int32
          rows.each do |row|
            first, last = yield row
            (first...last).each { |index| result << index }
          end
          result
        end
      end

      # :nodoc:
      #
      # Names of columns in predicates, where dots lead to the fields of structs.
      module Path
        extend self

        # Splits a name with dots, except those in double quotes.
        def split(name : String) : Array(String)
          parts = name.scan(/"((?:[^"]|"")*)"|([^."]+)/).map { |match| match[1]?.try(&.gsub("\"\"", '"')) || match[2] }
          parts.join('.') { |part| name.includes?('"') && name.includes?(SQL.quote(part)) ? SQL.quote(part) : part } == name ? parts : [name]
        end

        # Returns the column of `columns` named `name`, or the field of a struct that it leads to.
        def column?(columns : Array(ColumnInfo), name : String) : ColumnInfo?
          if found = columns.find { |column| column.name == name }
            return found
          end
          split(name).each do |part|
            found = columns.find { |column| column.name == part } || columns.find { |column| SQL.same_name?(column.name, part) } || return
            columns = found.type == "struct" ? found.children : [] of ColumnInfo
          end
          found
        end

        # Returns `predicates` with literals in the form of the columns of `schema`, or the fields
        # of structs in them.
        def normalize(predicates : Array(Arrow::Predicate), schema : Arrow::Schema) : Array(Arrow::Predicate)
          schema = with_fields(schema, predicates)
          Arrow::Predicate.normalize_for_schema(predicates.map { |predicate| uuids(predicate, schema) }, schema)
        end

        # Reads the text of UUIDs, which `Arrow::Predicate` compares by its characters.
        private def uuids(predicate : Arrow::Predicate, schema : Arrow::Schema) : Arrow::Predicate
          left, right = predicate.left.try { |inner| uuids(inner, schema) }, predicate.right.try { |inner| uuids(inner, schema) }
          value, values = predicate.value, predicate.values
          if schema.index_of?(predicate.column).try { |index| schema[index].data_type } == ColumnTypes::UUID
            value = uuid(value)
            values = values.try(&.map { |item| uuid(item).as(Arrow::PredicateValue) })
          end
          Arrow::Predicate.new(predicate.kind, column: predicate.column, op: predicate.op, value: value, values: values, negated: predicate.negated?, left: left, right: right)
        end

        private def uuid(value : Arrow::PredicateValue) : Arrow::PredicateValue
          value.is_a?(String) ? Text.parse?(value, ColumnTypes::UUID).as?(Bytes) || value : value
        end

        # Returns the indices that lead from the columns of `schema` to the field `name`, or `nil`
        # if there is none. A column whose name has the dots comes first.
        def find?(schema : Arrow::Schema, name : String) : Array(Int32)?
          if index = schema.index_of?(name)
            return [index]
          end
          parts = split(name)
          (1...parts.size).reverse_each do |count|
            index = Reshape.index(schema.fields, parts.first(count).join('.')) || next
            below(schema[index].data_type, parts[count..]).try { |path| return [index] + path }
          end
        end

        private def below(type : Arrow::DataType, parts : Array(String)) : Array(Int32)?
          parts.map do |part|
            return unless type.struct?
            fields = type.child_fields || return
            index = Reshape.index(fields, part) || return
            type = fields[index].data_type
            index
          end
        end

        # Returns the field at the end of `path`.
        def field(schema : Arrow::Schema, path : Array(Int32)) : Arrow::Field
          path[1..].reduce(schema[path[0]]) { |field, index| field.data_type.child_field(index) }
        end

        # Returns `schema` with the fields of structs that `predicates` name as further columns.
        def with_fields(schema : Arrow::Schema, predicates : Array(Arrow::Predicate)) : Arrow::Schema
          extra = Arrow::Predicate.collect_columns(predicates).compact_map do |name|
            next if schema.index_of?(name)
            find?(schema, name).try { |path| field(schema, path).with_name(name) }
          end
          extra.empty? ? schema : Arrow::Schema.new(schema.fields + extra)
        end

        # Returns the value at the end of `path` in a row of `batch`.
        def value(batch : Arrow::RecordBatch, path : Array(Int32), row : Int32) : Scalar
          value(batch[path[0]], path, row)
        end

        # Returns the value at the end of `path`, after its first step, in a row of `array`.
        def value(array : Arrow::ColumnArray, path : Array(Int32), row : Int32) : Scalar
          path.each(start: 1, count: path.size - 1) do |index|
            return if array.null?(row)
            return unless array.is_a?(Arrow::StructArray)
            array = array.child(index)
          end
          Scalars.get(array, row)
        end
      end
    end
  end
end
