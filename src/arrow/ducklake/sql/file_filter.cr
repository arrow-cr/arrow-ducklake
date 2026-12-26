module Arrow
  module DuckLake
    module SQL
      # :nodoc:
      #
      # The part of the predicates of a scan that the catalog database can check, so that it does not
      # have to send the files that they exclude. It compares the text of the bounds, for the types
      # where that is possible without errors. What it excludes, `Pruner` would exclude too.
      class FileFilter
        # Values that a predicate allows for a column, as the catalog writes them and as numbers.
        private record Range, low : String?, high : String?, from : Float64? = nil, to : Float64? = nil

        # Most columns whose statistics one query joins.
        private MAX_COLUMNS = 3

        INTEGERS   = {"int8", "int16", "int32", "int64", "uint8", "uint16", "uint32", "uint64"}
        TIMESTAMPS = {"timestamp", "timestamp_s", "timestamp_ms", "timestamp_us", "timestamp_ns", "timestamptz"}

        # Columns whose statistics decide.
        getter columns = [] of ColumnInfo
        # Conditions for each of them.
        @conditions = [] of Array(String)
        # Numbers that the predicates allow for each of them.
        @allowed = [] of {Float64, Float64}

        def initialize(@state : TableState, predicates : Array(Arrow::Predicate))
          predicates.each { |predicate| add(predicate) }
        end

        def empty? : Bool
          @conditions.empty?
        end

        # Alias of the statistics of the column number `index` in the query.
        def self.table(index : Int32) : String
          "stats#{index}"
        end

        # SQL condition that is true for files without matching rows.
        def excluded : String
          @conditions.map_with_index do |conditions, i|
            table = FileFilter.table(i)
            # as `Pruner`, which takes both bounds or none
            "(#{table}.null_count IS NOT NULL AND #{table}.min_value IS NOT NULL AND #{table}.max_value IS NOT NULL AND (#{conditions.join(" OR ")}))"
          end.join(" OR ")
        end

        # Whether at least half of the range of values of the table is wanted. Then the database would
        # check all files to exclude few of them, and the next plan would have to load them all.
        def wide?(conn : Connection) : Bool
          ids = @columns.join(", ", &.column_id)
          bounds = conn.query("SELECT column_id, min_value, max_value FROM ducklake_table_column_stats WHERE table_id = ? AND column_id IN (#{ids})", [@state.info.table_id] of Value)
            .to_h { |row| {SQL.int(row[0]), {SQL.str?(row[1]), SQL.str?(row[2])}} }
          @columns.each_with_index.all? do |column, i|
            low, high = bounds[column.column_id]? || return false
            from = number(low, column.type) || return false
            to = number(high, column.type) || return false
            {to, @allowed[i][1]}.min - {from, @allowed[i][0]}.max >= (to - from) / 2
          end
        end

        private def number(text : String?, type : String) : Float64?
          case type
          when .in?(INTEGERS) then text.try(&.to_f64?)
          when "varchar"      then nil
          else
            if text && (match = text.match(/\A(\d{4})-(\d\d)-(\d\d)/))
              (Time.utc(match[1].to_i, match[2].to_i, match[3].to_i) - Time::UNIX_EPOCH).total_days
            end
          end
        rescue ArgumentError
          nil
        end

        private def add(predicate : Arrow::Predicate) : Nil
          case predicate.kind
          when .and?
            predicate.left.try { |part| add(part) }
            predicate.right.try { |part| add(part) }
          when .compare?
            op = predicate.op
            add(predicate.column, [predicate.value], op.eq? || op.gt? || op.gte?, op.eq? || op.lt? || op.lte?)
          when .in_list?
            add(predicate.column, predicate.values || [] of Arrow::PredicateValue, true, true) unless predicate.negated?
          end
        end

        # Rows must have a value from the least of `values` on if `low`, and up to the largest if `high`.
        private def add(name : String, values : Array(Arrow::PredicateValue), low : Bool, high : Bool) : Nil
          return if values.empty? || !(low || high)
          column = Path.column?(@state.columns, name)
          return unless column && !column.nested?
          # Bounds are in the type that the column had when the file was written.
          return if @state.history.any? { |version| version.column_id == column.column_id && version.type != column.type }
          range = range(column.type, values, column) || return
          index = @columns.index { |known| known.column_id == column.column_id } || @columns.size
          return if index == MAX_COLUMNS
          table = FileFilter.table(index)
          conditions = [] of String
          range.low.try { |text| conditions << below("#{table}.max_value", text, column.type) } if low
          range.high.try { |text| conditions << above("#{table}.min_value", text, column.type) } if high
          return if conditions.empty?
          if index == @columns.size
            @columns << column
            @conditions << [] of String
            @allowed << {-Float64::INFINITY, Float64::INFINITY}
          end
          @conditions[index].concat(conditions)
          from, to = @allowed[index]
          range.from.try { |number| from = {from, number}.max } if low
          range.to.try { |number| to = {to, number}.min } if high
          @allowed[index] = {from, to}
        end

        private def range(type : String, values : Array(Arrow::PredicateValue), column : ColumnInfo) : Range?
          case type
          when .in?(INTEGERS)
            numbers = values.map { |value| value.is_a?(Int) ? value.to_i128 : return }
            Range.new(numbers.min.to_s, numbers.max.to_s, numbers.min.to_f64, numbers.max.to_f64)
          when "varchar"
            texts = values.map { |value| value.is_a?(String) ? value : return }
            Range.new(texts.min.to_slice.hexstring, texts.max.to_slice.hexstring)
          when "date"
            days = values.map { |value| value.is_a?(Int) ? value.to_i64 : return }
            Range.new(day(days.min), day(days.max), days.min.to_f64, days.max.to_f64)
          when .in?(TIMESTAMPS)
            ticks = Text.ticks(column.arrow_type) * 86_400
            days = values.map { |value| value.is_a?(Int) ? value.to_i64 // ticks : return }
            # Other clients can write times with an offset.
            Range.new(day(days.min - 1), day(days.max + 1), days.min.to_f64, days.max.to_f64)
          end
        end

        # Days since 1970 of years with four digits.
        private DAYS = -719_162_i64..2_932_896_i64

        private def day(days : Int64) : String?
          (Time::UNIX_EPOCH + days.days).to_s("%Y-%m-%d") if DAYS.includes?(days)
        end

        private def below(bound : String, text : String, type : String) : String
          if type.in?(INTEGERS)
            size = "octet_length(#{bound})"
            return "(#{negative(bound)} AND (#{size} > #{text.size} OR (#{size} = #{text.size} AND #{bound} COLLATE \"C\" > '#{text}')))" if text.starts_with?('-')
            "(#{negative(bound)} OR (#{positive(bound)} AND (#{size} < #{text.size} OR (#{size} = #{text.size} AND #{bound} COLLATE \"C\" < '#{text}'))))"
          else
            compare(bound, '<', text, type)
          end
        end

        private def above(bound : String, text : String, type : String) : String
          if type.in?(INTEGERS)
            size = "octet_length(#{bound})"
            return "(#{positive(bound)} OR (#{negative(bound)} AND (#{size} < #{text.size} OR (#{size} = #{text.size} AND #{bound} COLLATE \"C\" < '#{text}'))))" if text.starts_with?('-')
            "(#{positive(bound)} AND (#{size} > #{text.size} OR (#{size} = #{text.size} AND #{bound} COLLATE \"C\" > '#{text}')))"
          else
            compare(bound, '>', text, type)
          end
        end

        private def negative(bound : String) : String
          "#{bound} COLLATE \"C\" BETWEEN '-0' AND '-:'"
        end

        private def positive(bound : String) : String
          "#{bound} COLLATE \"C\" BETWEEN '0' AND ':'"
        end

        private def compare(bound : String, sign : Char, text : String, type : String) : String
          case type
          when "varchar" then "convert_to(#{bound}, 'UTF8') #{sign} decode('#{text}', 'hex')"
          when "date"    then "(octet_length(#{bound}) = 10 AND #{bound} COLLATE \"C\" #{sign} '#{text}')"
          else                "(substr(#{bound}, 5, 1) = '-' AND substr(#{bound}, 12, 1) <> '(' AND left(#{bound}, 10) COLLATE \"C\" #{sign} '#{text}')"
          end
        end
      end
    end
  end
end
