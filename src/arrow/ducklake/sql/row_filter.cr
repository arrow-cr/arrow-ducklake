module Arrow
  module DuckLake
    module SQL
      # Evaluates predicates exactly, row by row, with the three-valued logic of SQL.
      class RowFilter
        # Where a column of the predicate is: the name of a column in the batches, the way from it
        # to the field of a struct, and the type.
        private record Source, column : String, path : Array(Int32), type : Arrow::DataType

        @sources : Hash(String, Source)

        # Creates a filter for rows of `schema`. String literals for dates, times, timestamps and
        # UUIDs are parsed as values of the column. A name with dots leads to the field of a struct.
        def initialize(predicate : Arrow::Predicate, schema : Arrow::Schema)
          @predicate = predicate
          @sources = predicate.referenced_columns.to_h do |name|
            path = Path.find?(schema, name) || raise Arrow::SchemaError.new("Column #{name.inspect} does not exist")
            {name, Source.new(schema[path[0]].name, path, Path.field(schema, path).data_type)}
          end
        end

        # Names of the columns the filter reads.
        def columns : Set(String)
          @sources.each_value.map(&.column).to_set
        end

        # Returns `true` if row `row` of `batch` matches. NULL and unknown do not.
        def matches?(batch : Arrow::RecordBatch, row : Int32) : Bool
          evaluate(@predicate, batch, row) == true
        end

        private def evaluate(predicate : Arrow::Predicate, batch : Arrow::RecordBatch, row : Int32) : Bool?
          case predicate.kind
          in .and?
            left = evaluate(predicate.left.not_nil!, batch, row)
            return false if left == false
            right = evaluate(predicate.right.not_nil!, batch, row)
            right == false ? false : (left.nil? || right.nil? ? nil : true)
          in .or?
            left = evaluate(predicate.left.not_nil!, batch, row)
            return true if left
            right = evaluate(predicate.right.not_nil!, batch, row)
            right ? true : (left.nil? || right.nil? ? nil : false)
          in .not?
            inner = evaluate(predicate.left.not_nil!, batch, row)
            inner.nil? ? nil : !inner
          in .always_false?
            false
          in .is_null?
            value(predicate, batch, row).nil?
          in .is_not_null?
            !value(predicate, batch, row).nil?
          in .compare?
            value = value(predicate, batch, row)
            literal = predicate.value
            return if value.nil? || literal.nil?
            order = compare(value, literal, type(predicate), predicate.op)
            case predicate.op
            in .eq?  then order == 0
            in .neq? then order != 0
            in .lt?  then order < 0
            in .lte? then order <= 0
            in .gt?  then order > 0
            in .gte? then order >= 0
            end
          in .in_list?
            value = value(predicate, batch, row)
            return if value.nil?
            values = predicate.values || [] of Arrow::PredicateValue
            found = values.any? { |entry| !entry.nil? && compare(value, entry, type(predicate), Arrow::PredicateOp::Eq) == 0 }
            return !predicate.negated? if found
            values.any?(Nil) ? nil : predicate.negated?
          end
        end

        private def type(predicate : Arrow::Predicate) : Arrow::DataType
          @sources[predicate.column].type
        end

        private def value(predicate : Arrow::Predicate, batch : Arrow::RecordBatch, row : Int32) : Scalar
          source = @sources[predicate.column]
          Path.value(batch[source.column], source.path, row)
        end

        private def compare(value : Scalar, literal : Scalar, type : Arrow::DataType, op : Arrow::PredicateOp) : Int32
          if literal.is_a?(String) && (type.fixed_size_binary? || !value.is_a?(String | Bytes | Datums | Arrow::IntervalMonthDayNano))
            return compare_text(value, literal, type)
          end
          if type.decimal128? && value.is_a?(Int128)
            case literal
            when Float32, Float64
              return Scalars.compare(Text.format(value, type).to_f64, literal)
            when Int128
              # unscaled, as everywhere in Arrow::Predicate
            when Int
              return Scalars.compare(value, literal.to_i128 * 10_i128 ** type.decimal_scale.to_i)
            end
          end
          comparable!(value, literal, type)
          Scalars.compare(value, literal)
        end

        # A literal with more digits than the type lies between two values of the column.
        private def compare_text(value : Scalar, literal : String, type : Arrow::DataType) : Int32
          if type.kind.timestamp? || type.kind.time64?
            nanos = type.kind.time64? ? Arrow::DataType.time64(Arrow::TimeUnit::Nanosecond) : Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond, type.timezone)
            parsed = Text.parse?(literal, type)
            invalid(literal, type) if parsed.nil?
            order = Scalars.compare(value, parsed)
            return order unless order == 0 && (fine = Text.parse?(literal, nanos).as?(Int64))
            finer = fine % (1_000_000_000 // Text.ticks(type)) > 0
            return finer ? -1 : 0
          end
          parsed = Text.parse?(literal, type)
          if parsed.nil? && (number = literal.to_f64?) && type.numeric?
            return compare(value, number, type, Arrow::PredicateOp::Eq)
          end
          invalid(literal, type) if parsed.nil?
          Scalars.compare(value, parsed)
        end

        private def comparable!(value : Scalar, literal : Scalar, type : Arrow::DataType) : Nil
          same = case value
                 when Bool                                then literal.is_a?(Bool)
                 when String, Bytes                       then literal.is_a?(String | Bytes)
                 when Datums, Arrow::IntervalMonthDayNano then false
                 else                                          literal.is_a?(Number)
                 end
          invalid(literal, type) unless same
        end

        private def invalid(literal : Scalar, type : Arrow::DataType) : NoReturn
          raise Arrow::Error.new("Cannot compare a column of type #{type} with #{literal.inspect}")
        end
      end
    end
  end
end
