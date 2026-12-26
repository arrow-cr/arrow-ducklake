module Arrow
  module DuckLake
    module SQL
      # A default that is an SQL expression, such as `now()` or `(price * 2)`.
      #
      # Evaluates the expressions that defaults usually are, with DuckDB's results:
      #
      # - numbers, strings, `true`, `false`, `NULL`, `DATE '...'` and other literals with a type, `CAST`
      # - `+ - * / // % ||`, comparisons, `IS [NOT] NULL`, `AND`, `OR`, `NOT` and `CASE WHEN`
      # - `now()`, `current_timestamp`, `localtimestamp`, `current_date`, `today()`, and intervals, all in UTC
      # - `uuid()`, `gen_random_uuid()`, `uuidv4()`, `uuidv7()` and `random()`, which differ in every row
      # - `coalesce`, `ifnull`, `nullif`, `concat`, `lower`, `upper`, `trim`, `length`, `abs`, `round`, `floor`,
      #   `ceil`, `trunc`, `year`, `month`, `day`, `date_trunc`, `list_value` and `struct_pack`
      #
      # Raises `Arrow::UnsupportedError` for everything else, which only DuckDB can evaluate.
      #
      # ```
      # Arrow::DuckLake::SQL::Expression.new("upper('a') || 1").evaluate(column) # => "A1"
      # ```
      class Expression
        private lib LibFloat
          fun fmod(a : LibC::Double, b : LibC::Double) : LibC::Double
        end

        private MAX_SIZE      =  65_536
        private MAX_STEPS     = 100_000
        private MAX_DEPTH     =     100
        private MAX_OPERATORS =    1000

        private INTEGER     = Arrow::DataType.decimal128(38, 0)
        private DOUBLE      = Arrow::DataType.float64
        private VARCHAR     = Arrow::DataType.utf8_view
        private BOOLEAN     = Arrow::DataType.boolean
        private DATE        = Arrow::DataType.date32
        private INTERVAL    = Arrow::DataType.interval
        private TIMESTAMP   = Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond)
        private TIMESTAMPTZ = Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond, "UTC")

        # A value with its type, or the named parts of a list or struct.
        private record Value, scalar : Scalar, type : Arrow::DataType = Arrow::DataType.null, parts : Array({String?, Value})? = nil do
          def null? : Bool
            scalar.nil? && parts.nil?
          end
        end

        private NULL = Value.new(nil)

        private abstract class Node
        end

        private class Constant < Node
          getter value : Value

          def initialize(@value)
          end
        end

        private class Call < Node
          getter name : String
          getter arguments : Array(Node)
          getter names : Array(String?)

          def initialize(@name, @arguments, @names = [] of String?)
          end
        end

        private class Cast < Node
          getter argument : Node
          getter type : Arrow::DataType

          def initialize(@argument, @type)
          end
        end

        private class Case < Node
          getter branches : Array({Node, Node})
          getter default : Node?

          def initialize(@branches, @default)
          end
        end

        # SQL text of the expression.
        getter text : String
        # Returns `true` if the value can be another one in each row.
        getter? volatile : Bool

        @root : Node
        @steps = 0

        # Parses `text`. Raises `Arrow::UnsupportedError` if this class cannot evaluate it.
        def initialize(@text : String)
          parser = Parser.new(@text)
          @root = parser.parse
          @volatile = parser.volatile?
        end

        # Returns the value for a row of `column` that is written at `now`.
        # Raises `Arrow::Error` if it does not fit the column.
        def evaluate(column : ColumnInfo, now : Time = Time.utc) : Scalar
          @steps = 0
          convert(evaluate(@root, now), column)
        rescue ex : OverflowError | DivisionByZeroError
          raise Arrow::Error.new("Cannot evaluate the default #{@text.inspect} of column #{column.name.inspect}: #{ex.message}", cause: ex)
        end

        private def convert(value : Value, column : ColumnInfo) : Scalar
          return if value.null?
          if parts = value.parts
            case column.type
            when "list"
              return Datums.new(parts.map { |_, part| convert(part, column.children[0]).as(Scalar) }) if parts.all?(&.[0].nil?)
            when "struct"
              if parts.all? { |name, _| column.children.any? { |child| SQL.same_name?(child.name, name || "") } }
                return Datums.new(column.children.map do |child|
                  found = parts.find { |name, _| SQL.same_name?(child.name, name || "") }
                  found ? convert(found[1], child).as(Scalar) : nil.as(Scalar)
                end)
              end
            end
            raise Arrow::UnsupportedError.new("The default #{@text.inspect} is not a value of type #{column.type} for column #{column.name.inspect}")
          end
          scalar = value.scalar
          result = if scalar.is_a?(String) && value.type.kind.utf8_view? && !column.type.in?("varchar", "json")
                     parsed = Text.parse?(scalar.strip, column)
                     raise Arrow::Error.new("The default #{scalar.inspect} is not a value of type #{column.type} for column #{column.name.inspect}") if parsed.nil?
                     parsed
                   else
                     raise Arrow::UnsupportedError.new("The default #{@text.inspect} is not a value of type #{column.type}") if column.nested? || column.type.in?("variant", "geometry")
                     Convert.scalar(scalar, value.type, column.arrow_type)
                   end
          check_json(result) if column.type == "json" && result.is_a?(String)
          raise Arrow::Error.new("The default #{@text.inspect} does not fit type #{column.type}") unless column.fits?(result)
          result
        end

        private def check_json(text : String) : Nil
          JSON.parse(text)
        rescue ex : JSON::ParseException
          raise Arrow::Error.new("The default #{text.inspect} is not JSON: #{ex.message}", cause: ex)
        end

        private def evaluate(node : Node, now : Time) : Value
          raise Arrow::UnsupportedError.new("The default #{@text[0, 200].inspect} takes too long to evaluate") if (@steps += 1) > MAX_STEPS
          case node
          when Constant then node.value
          when Cast
            value = evaluate(node.argument, now)
            return NULL if value.null?
            Value.new(Convert.scalar(scalar(value), value.type, node.type), node.type)
          when Case
            results = node.branches.map(&.[1])
            node.default.try { |default| results << default }
            node.branches.each do |condition, result|
              return unified(evaluate(result, now), results, now) if boolean(evaluate(condition, now))
            end
            node.default.try { |default| unified(evaluate(default, now), results, now) } || NULL
          when Call then call(node, now)
          else           raise Arrow::UnsupportedError.new("Unknown expression")
          end
        end

        # Numbers have the type that all of the possible `results` fit in.
        private def unified(value : Value, results : Array(Node), now : Time) : Value
          return value unless whole?(value) || value.type.decimal?
          results.each do |node|
            other = begin
              evaluate(node, now)
            rescue Arrow::Error | OverflowError | DivisionByZeroError
              next
            end
            return Value.new(float(number(value)), DOUBLE) if other.type.float?
            value = decimal(number(value).as({Int128, Int32})[0], 0) if whole?(value) && other.type.decimal? && !whole?(other)
          end
          value
        end

        private def call(node : Call, now : Time) : Value
          case node.name
          when "coalesce"
            node.arguments.each do |argument|
              value = evaluate(argument, now)
              return unified(value, node.arguments, now) unless value.null?
            end
            return NULL
          when "and", "or"
            # unknown unless one side decides
            decisive = node.name == "or"
            values = node.arguments.map { |argument| boolean(evaluate(argument, now)) }
            return flag(decisive) if values.includes?(decisive)
            return values.includes?(nil) ? NULL : flag(!decisive)
          end
          values = node.arguments.map { |argument| evaluate(argument, now) }
          case node.name
          when "is_null"     then return flag(values[0].null?)
          when "is_not_null" then return flag(!values[0].null?)
          when "concat"      then return string(values.reject(&.null?).join { |value| text(value) })
          when "nullif"
            return values[0] if values.any?(&.null?)
            return compare(values[0], values[1]) == 0 ? NULL : values[0]
          when "list_value", "struct_pack"
            return Value.new(nil, parts: values.map_with_index { |value, i| {node.names[i]?, value} })
          end
          return NULL if values.any?(&.null?)
          function(node.name, values, now)
        end

        private def function(name : String, values : Array(Value), now : Time) : Value
          first = values[0]?
          case name
          when "now"                                    then Value.new(micros(now), TIMESTAMPTZ)
          when "localtimestamp"                         then Value.new(micros(now), TIMESTAMP)
          when "today"                                  then Value.new((micros(now) // 86_400_000_000).to_i32, DATE)
          when "random"                                 then Value.new(rand, DOUBLE)
          when "uuid"                                   then Value.new(::UUID.random.bytes.to_slice.dup, ColumnTypes::UUID)
          when "uuidv7"                                 then Value.new(::UUID.v7.bytes.to_slice.dup, ColumnTypes::UUID)
          when "lower"                                  then string(text(first).downcase)
          when "upper"                                  then string(text(first).upcase)
          when "trim"                                   then string(text(first).strip(' '))
          when "length"                                 then integer(text(first).size)
          when "||"                                     then string(text(first) + text(values[1]))
          when "not"                                    then flag(!boolean(first))
          when "negate"                                 then first.not_nil!.scalar.is_a?(Arrow::IntervalMonthDayNano) ? Value.new(negate(interval(first)), INTERVAL) : arithmetic("-", integer(0), first.not_nil!)
          when "=", "<>", "<", "<=", ">", ">="          then flag(compare(name, first.not_nil!, values[1]))
          when "+", "-", "*", "/", "//", "%"            then arithmetic(name, first.not_nil!, values[1])
          when "abs", "round", "floor", "ceil", "trunc" then rounded(name, first.not_nil!)
          when "year", "month", "day"                   then integer(calendar(first.not_nil!)[{"year" => 0, "month" => 1, "day" => 2}[name]])
          when "date_trunc"                             then truncated(text(first).downcase, values[1])
          else                                               span(name.lchop("to_"), first.not_nil!)
          end
        end

        private def micros(now : Time) : Int64
          (now - Time::UNIX_EPOCH).total_microseconds.floor.to_i64
        end

        private def flag(value : Bool) : Value
          Value.new(value, BOOLEAN)
        end

        private def string(value : String) : Value
          Value.new(value, VARCHAR)
        end

        private def integer(value : Int) : Value
          Value.new(value.to_i128, INTEGER)
        end

        private def scalar(value : Value) : Scalar
          raise Arrow::UnsupportedError.new("Lists and structs in the default #{@text.inspect} can only be its result") if value.parts
          value.scalar
        end

        private def text(value : Value?) : String
          value = value.not_nil!
          result = scalar(value)
          raise Arrow::UnsupportedError.new("Blobs in the default #{@text.inspect} have no text") if value.type.kind.binary_view?
          Text.format(result, value.type)
        end

        private def boolean(value : Value?) : Bool?
          return if value.nil? || value.null?
          Convert.scalar(scalar(value), value.type, BOOLEAN).as(Bool)
        end

        private def interval(value : Value?) : Arrow::IntervalMonthDayNano
          value.not_nil!.scalar.as(Arrow::IntervalMonthDayNano)
        end

        private def negate(value : Arrow::IntervalMonthDayNano) : Arrow::IntervalMonthDayNano
          Arrow::IntervalMonthDayNano.new(0 - value.months, 0 - value.days, 0_i64 - value.nanoseconds)
        end

        # Returns the number as an unscaled integer and its scale, or as a float.
        private def number(value : Value) : {Int128, Int32} | Float64
          case found = scalar(value)
          when Float32, Float64 then found.to_f64
          when Bool             then {found ? 1_i128 : 0_i128, 0}
          when Arrow::Int256    then {SQL.predicate_value(found).as?(Int128) || raise(OverflowError.new), 0}
          when String           then number(Value.new(Convert.scalar(found, VARCHAR, DOUBLE), DOUBLE))
          when Int
            raise Arrow::UnsupportedError.new("The default #{@text.inspect} calculates with a value of type #{value.type}, which only DuckDB can evaluate") unless value.type.decimal? || value.type.integer?
            {found.to_i128, value.type.decimal? ? value.type.decimal_scale.to_i : 0}
          else
            raise Arrow::UnsupportedError.new("The default #{@text.inspect} calculates with a value of type #{value.type}, which only DuckDB can evaluate")
          end
        end

        private def float(value : {Int128, Int32} | Float64) : Float64
          value.is_a?(Float64) ? value : value[0].to_f64 / 10.0 ** value[1]
        end

        private def whole?(value : Value) : Bool
          value.type == INTEGER || value.type.integer? || value.type == ColumnTypes::INT128
        end

        # Integers have a type of their own, since they are divided differently.
        private def decimal(value : Int128, scale : Int32, whole : Bool = false) : Value
          raise OverflowError.new if scale > 38
          Value.new(value, whole ? INTEGER : Arrow::DataType.decimal128(scale == 0 ? 37 : 38, scale))
        end

        private def arithmetic(operator : String, left : Value, right : Value) : Value
          a, b = left.scalar, right.scalar
          if operator.in?("+", "-")
            if b.is_a?(Arrow::IntervalMonthDayNano)
              amount = operator == "-" ? negate(b) : b
              return Value.new(Arrow::IntervalMonthDayNano.new(a.months + amount.months, a.days + amount.days, a.nanoseconds + amount.nanoseconds), INTERVAL) if a.is_a?(Arrow::IntervalMonthDayNano)
              return shifted(left, amount)
            end
            return shifted(right, a) if a.is_a?(Arrow::IntervalMonthDayNano) && operator == "+"
            if a.is_a?(Int32) && left.type.kind.date32? && (days = number(right)).is_a?(Tuple) && days[1] == 0
              return Value.new((operator == "+" ? a.to_i64 + days[0].to_i64 : a.to_i64 - days[0].to_i64).to_i32, DATE)
            end
          end
          x, y = number(left), number(right)
          whole = whole?(left) && whole?(right)
          raise DivisionByZeroError.new if float(y) == 0 && (operator == "//" || (operator == "%" && x.is_a?(Tuple) && y.is_a?(Tuple)))
          # only integers have a division without a fraction
          operator = "/" if operator == "//" && !(whole)
          if operator == "/" || x.is_a?(Float64) || y.is_a?(Float64)
            return floats(operator, float(x), float(y))
          end
          x, y = x.as({Int128, Int32}), y.as({Int128, Int32})
          return decimal(x[0] * y[0], x[1] + y[1], whole) if operator == "*"
          scale = Math.max(x[1], y[1])
          p, q = x[0] * 10_i128 ** (scale - x[1]), y[0] * 10_i128 ** (scale - y[1])
          case operator
          when "+" then decimal(p + q, scale, whole)
          when "-" then decimal(p - q, scale, whole)
          else
            raise DivisionByZeroError.new if q == 0
            operator == "%" ? decimal(p.remainder(q), scale, whole) : integer(p.tdiv(q))
          end
        end

        private def floats(operator : String, a : Float64, b : Float64) : Value
          result = case operator
                   when "+" then a + b
                   when "-" then a - b
                   when "*" then a * b
                   when "%" then b == 0 ? Float64::NAN : b.infinite? && a.finite? ? a : LibFloat.fmod(a, b)
                   else          a / b
                   end
          Value.new(result, DOUBLE)
        end

        private def rounded(name : String, value : Value) : Value
          found = number(value)
          if whole?(value)
            return value unless name.in?("abs", "floor", "ceil")
            return name == "abs" ? integer(found.as({Int128, Int32})[0].abs) : Value.new(float(found), DOUBLE)
          end
          if found.is_a?(Float64)
            return Value.new(case name
            when "abs"   then found.abs
            when "round" then found.round(:ties_away)
            when "floor" then found.floor
            when "ceil"  then found.ceil
            else              found.trunc
            end, DOUBLE)
          end
          unscaled, scale = found
          return decimal(unscaled.abs, scale) if name == "abs"
          unit = 10_i128 ** scale
          decimal(case name
          when "round" then (unscaled.abs + unit // 2).tdiv(unit) * unscaled.sign
          when "floor" then unscaled // unit
          when "ceil"  then 0_i128 - ((0_i128 - unscaled) // unit)
          else              unscaled.tdiv(unit)
          end, 0)
        end

        private def compare(operator : String, a : Value, b : Value) : Bool
          order = compare(a, b)
          case operator
          when "="  then order == 0
          when "<>" then order != 0
          when "<"  then order < 0
          when "<=" then order <= 0
          when ">"  then order > 0
          else           order >= 0
          end
        end

        private def compare(a : Value, b : Value) : Int32
          return Scalars.compare(scalar(a), scalar(b)) if a.type == b.type
          x, y = number(a), number(b)
          if x.is_a?(Float64) || y.is_a?(Float64)
            Scalars.compare(float(x), float(y))
          else
            scale = Math.max(x[1], y[1])
            x[0] * 10_i128 ** (scale - x[1]) <=> y[0] * 10_i128 ** (scale - y[1])
          end
        end

        # Adds an interval to a date or timestamp. The last day of a month stays in the month.
        private def shifted(value : Value, by : Arrow::IntervalMonthDayNano) : Value
          type = value.type.timezone ? TIMESTAMPTZ : TIMESTAMP
          at = Convert.scalar(scalar(value), value.type, type).as(Int64)
          return Value.new(at, type) if at.in?(Text::TS_MAX, -Text::TS_MAX)
          year, month, day = Text.civil(at // 86_400_000_000)
          months = year * 12 + month - 1 + by.months
          year, month = months // 12, (months % 12).to_i32 + 1
          following = months + 1
          last = Text.days(following // 12, (following % 12).to_i32 + 1, 1) - Text.days(year, month, 1)
          days = Text.days(year, month, 1) + Math.min(day.to_i64, last) - 1 + by.days
          Value.new(days * 86_400_000_000 + at % 86_400_000_000 + by.nanoseconds // 1000, type)
        end

        private def calendar(value : Value) : {Int64, Int32, Int32}
          case value.type.kind
          when .date32?, .timestamp?, .utf8_view?
            Text.civil(Convert.scalar(scalar(value), value.type, DATE).as(Int32).to_i64)
          else raise Arrow::UnsupportedError.new("The default #{@text.inspect} takes a date from a value of type #{value.type}")
          end
        end

        private def truncated(unit : String, value : Value) : Value
          year, month, _ = calendar(value)
          type = value.type.timezone ? TIMESTAMPTZ : TIMESTAMP
          at = Convert.scalar(scalar(value), value.type, type).as(Int64)
          days = at // 86_400_000_000
          result = case unit
                   when "year"        then Text.days(year, 1, 1) * 86_400_000_000
                   when "quarter"     then Text.days(year, (month - 1) // 3 * 3 + 1, 1) * 86_400_000_000
                   when "month"       then Text.days(year, month, 1) * 86_400_000_000
                   when "week"        then (days - (days + 3) % 7) * 86_400_000_000
                   when "day"         then days * 86_400_000_000
                   when "hour"        then at - at % 3_600_000_000
                   when "minute"      then at - at % 60_000_000
                   when "second"      then at - at % 1_000_000
                   when "millisecond" then at - at % 1000
                   else                    raise Arrow::UnsupportedError.new("The default #{@text.inspect} has the unit #{unit.inspect}, which only DuckDB can evaluate")
                   end
          Value.new(result, type)
        end

        # Months, days and microseconds in one of the units of `to_days` and its like.
        private SPANS = {
          "millennia" => {12_000, 0, 0_i64}, "centuries" => {1200, 0, 0_i64}, "decades" => {120, 0, 0_i64}, "years" => {12, 0, 0_i64},
          "quarters" => {3, 0, 0_i64}, "months" => {1, 0, 0_i64}, "weeks" => {0, 7, 0_i64}, "days" => {0, 1, 0_i64}, "hours" => {0, 0, 3_600_000_000_i64},
          "minutes" => {0, 0, 60_000_000_i64}, "seconds" => {0, 0, 1_000_000_i64}, "milliseconds" => {0, 0, 1000_i64}, "microseconds" => {0, 0, 1_i64},
        }

        private def span(unit : String, value : Value) : Value
          months, days, micros = SPANS[unit]
          count = float(number(value))
          raise OverflowError.new unless count.finite?
          return Value.new(Arrow::IntervalMonthDayNano.new(0, 0, (count * micros).round.to_i64 * 1000), INTERVAL) if micros > 0
          Value.new(Arrow::IntervalMonthDayNano.new(count.to_i32 * months, count.to_i32 * days, 0_i64), INTERVAL)
        end

        # Reads SQL text into nodes.
        private class Parser
          getter? volatile = false

          # Number of arguments of each function, by its name here.
          private FUNCTIONS = {
            "now" => {"now", 0, 0}, "get_current_timestamp" => {"now", 0, 0}, "transaction_timestamp" => {"now", 0, 0},
            "current_localtimestamp" => {"localtimestamp", 0, 0}, "today" => {"today", 0, 0}, "random" => {"random", 0, 0},
            "uuid" => {"uuid", 0, 0}, "gen_random_uuid" => {"uuid", 0, 0}, "uuidv4" => {"uuid", 0, 0}, "uuidv7" => {"uuidv7", 0, 0},
            "lower" => {"lower", 1, 1}, "lcase" => {"lower", 1, 1}, "upper" => {"upper", 1, 1}, "ucase" => {"upper", 1, 1}, "trim" => {"trim", 1, 1},
            "length" => {"length", 1, 1}, "len" => {"length", 1, 1}, "abs" => {"abs", 1, 1}, "round" => {"round", 1, 1}, "floor" => {"floor", 1, 1},
            "ceil" => {"ceil", 1, 1}, "ceiling" => {"ceil", 1, 1}, "trunc" => {"trunc", 1, 1}, "year" => {"year", 1, 1}, "month" => {"month", 1, 1},
            "day" => {"day", 1, 1}, "date_trunc" => {"date_trunc", 2, 2}, "datetrunc" => {"date_trunc", 2, 2}, "coalesce" => {"coalesce", 1, 1000},
            "ifnull" => {"coalesce", 2, 2}, "nullif" => {"nullif", 2, 2}, "concat" => {"concat", 1, 1000}, "list_value" => {"list_value", 0, 100_000},
            "struct_pack" => {"struct_pack", 1, 1000},
          }

          private KEYWORDS = {"current_timestamp" => "now", "current_date" => "today", "localtimestamp" => "localtimestamp"}

          private PRECEDENCE = {"or" => 1, "and" => 2, "=" => 4, "<>" => 4, "!=" => 4, "==" => 4, "<" => 4, "<=" => 4, ">" => 4, ">=" => 4,
                                "is" => 4, "||" => 5, "+" => 6, "-" => 6, "*" => 7, "/" => 7, "//" => 7, "%" => 7, "::" => 9}

          private TOKEN = /\s*(?:(\d+(?:\.\d*)?(?:[eE][+-]?\d+)?|\.\d+(?:[eE][+-]?\d+)?)|'((?:[^']|'')*)'|"((?:[^"]|"")+)"|([A-Za-z_][A-Za-z_0-9]*)|(::|:=|\/\/|<=|>=|<>|!=|==|\|\||[-+*\/%(),=<>.\[\]]))/

          private enum Kind
            Number
            String
            Quoted
            Word
            Symbol
            End
          end

          private record Token, kind : Kind, text : ::String

          def initialize(@source : ::String)
            fail if @source.bytesize > MAX_SIZE || !@source.valid_encoding?
            @tokens = [] of Token
            position = 0
            size = @source.rstrip.bytesize
            while position < size
              match = TOKEN.match_at_byte_index(@source, position, Regex::MatchOptions::ANCHORED | Regex::MatchOptions::NO_UTF_CHECK) || fail
              @tokens << if text = match[1]?
                Token.new(:number, text)
              elsif text = match[2]?
                Token.new(:string, text.gsub("''", '\''))
              elsif text = match[3]?
                Token.new(:quoted, text.gsub("\"\"", '"'))
              elsif text = match[4]?
                Token.new(:word, text.downcase)
              else
                Token.new(:symbol, match[5])
              end
              position = match.byte_end(0)
            end
            @index = 0
            @depth = 0
            @operators = 0
          end

          def parse : Node
            node = expression(0)
            fail unless current.kind.end?
            node
          end

          private def fail : NoReturn
            raise Arrow::UnsupportedError.new("The default #{@source[0, 200].inspect} is an expression that only DuckDB can evaluate")
          end

          private def current : Token
            @tokens[@index]? || Token.new(:end, "")
          end

          private def advance : Token
            current.tap { @index += 1 }
          end

          private def symbol?(text : ::String) : Bool
            token = current
            return false unless token.text == text && (token.kind.symbol? || token.kind.word?)
            @index += 1
            true
          end

          private def expect(text : ::String) : Nil
            fail unless symbol?(text)
          end

          private def expression(level : Int32) : Node
            @depth += 1
            fail if @depth > MAX_DEPTH
            node = prefix
            while (token = current) && (token.kind.symbol? || token.kind.word?) && (rank = PRECEDENCE[token.text]?) && rank > level
              @index += 1
              # each operator adds a level to the tree
              fail if (@operators += 1) > MAX_OPERATORS
              node = case token.text
                     when "::" then cast(node, type_name(false))
                     when "is"
                       negated = symbol?("not")
                       expect("null")
                       Call.new(negated ? "is_not_null" : "is_null", [node] of Node)
                     else
                       name = {"!=" => "<>", "==" => "="}[token.text]? || token.text
                       Call.new(name, [node, expression(rank)] of Node)
                     end
            end
            @depth -= 1
            node
          end

          private def prefix : Node
            token = advance
            case token.kind
            when .number? then number(token.text)
            when .string? then Constant.new(Value.new(token.text, VARCHAR))
            when .symbol?
              case token.text
              when "("
                node = expression(0)
                expect(")")
                node
              when "-" then Call.new("negate", [expression(8)] of Node)
              when "+" then expression(8)
              when "[" then Call.new("list_value", arguments("]")[0])
              else          fail
              end
            when .quoted? then function(token.text.downcase)
            when .word?   then word(token.text)
            else               fail
            end
          end

          private def word(name : ::String) : Node
            case name
            when "true", "false" then return Constant.new(Value.new(name == "true", BOOLEAN))
            when "null"          then return Constant.new(NULL)
            when "not"           then return Call.new("not", [expression(3)] of Node)
            when "case"          then return cases
            when "cast"
              expect("(")
              node = expression(0)
              expect("as")
              node = cast(node, type_name(true))
              expect(")")
              return node
            end
            unless current.text == "(" && current.kind.symbol?
              if found = KEYWORDS[name]?
                return Call.new(found, [] of Node)
              end
              # a literal with its type, such as DATE '2024-01-01'
              fail unless current.kind.string?
              return cast(Constant.new(Value.new(advance.text, VARCHAR)), name)
            end
            function(name)
          end

          private def function(name : ::String) : Node
            expect("(")
            nodes, names = arguments(")")
            found, least, most = FUNCTIONS[name]? || (name.starts_with?("to_") && SPANS.has_key?(name[3..]) ? {name, 1, 1} : fail)
            fail unless least <= nodes.size <= most
            fail unless names.all? { |given| given.nil? != (found == "struct_pack") }
            @volatile = true if found.in?("random", "uuid", "uuidv7")
            Call.new(found, nodes, names)
          end

          private def arguments(last : ::String) : {Array(Node), Array(::String?)}
            nodes, names = [] of Node, [] of ::String?
            return {nodes, names} if symbol?(last)
            loop do
              name = nil
              if (token = current) && (token.kind.word? || token.kind.quoted?) && @tokens[@index + 1]?.try(&.text) == ":="
                name = token.text
                @index += 2
              end
              nodes << expression(0)
              names << name
              return {nodes, names} if symbol?(last)
              expect(",")
            end
          end

          private def cases : Node
            subject = current.text == "when" ? nil : expression(0)
            branches = [] of {Node, Node}
            while symbol?("when")
              condition = expression(0)
              condition = Call.new("=", [subject, condition] of Node) if subject
              expect("then")
              branches << {condition, expression(0)}
            end
            fail if branches.empty?
            default = symbol?("else") ? expression(0) : nil
            expect("end")
            Case.new(branches, default)
          end

          # Reads a type, in `CAST` up to the closing parenthesis.
          private def type_name(whole : Bool) : ::String
            token = advance
            fail unless token.kind.word? || token.kind.quoted?
            words = [token.text.downcase]
            while whole && current.kind.word?
              words << advance.text
            end
            name = words.join(' ')
            if symbol?("(")
              numbers = [advance.text]
              numbers << advance.text if symbol?(",")
              expect(")")
              name = "#{name}(#{numbers.join(',')})"
            end
            name
          end

          private def cast(node : Node, name : ::String) : Node
            type = begin
              ColumnTypes.to_arrow?(MacroTypes.normalize(name))
            rescue ArgumentError
              nil
            end
            fail if type.nil? || type.null? || type.nested? || type.kind.binary_view?
            Cast.new(node, type)
          end

          private def number(text : ::String) : Node
            if text.matches?(/[eE]/)
              return Constant.new(Value.new(text.to_f64? || fail, DOUBLE))
            end
            whole, _, fraction = text.partition('.')
            value = "#{whole}#{fraction}".to_i128? || fail
            fail if fraction.size > 38 || value.abs >= 10_i128 ** 38
            Constant.new(Value.new(value, Arrow::DataType.decimal128(whole.empty? ? fraction.size : 38, fraction.size)))
          end
        end
      end
    end
  end
end
