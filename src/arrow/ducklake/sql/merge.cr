module Arrow
  module DuckLake
    module SQL
      # :nodoc:
      #
      # Joins the rows of a table with a source and applies the clauses of a merge.
      class Merge
        PREFIX = "source."
        # Up to this many keys, files are chosen by the keys instead of their range.
        private MAX_KEY_LIST = 256

        private alias Clause = MergeClauses::Clause

        @source : Arrow::RecordBatch?
        @filters : Array(RowFilter?)
        @updates : Array(Array(ColumnInfo))
        @keys : Array(ColumnInfo)
        @source_schema : Arrow::Schema
        @joined_schema : Arrow::Schema

        def initialize(@editor : TableEditor, @state : TableState, @writer : FileWriter, @pool : Arrow::MemoryPool,
                       @batches : Array(Arrow::RecordBatch), names : Array(String), @clauses : Array(Clause))
          raise ArgumentError.new("A merge needs a key column") if names.empty?
          raise ArgumentError.new("A merge needs a clause") if @clauses.empty?
          @keys = names.map { |name| @state.column(name) }
          @source_schema = @batches.first?.try(&.schema) || Arrow::Schema.new(@keys.map(&.arrow_field))
          @joined_schema = Arrow::Schema.new(@state.schema.fields.map(&.with_nullable(true)) + @source_schema.fields.map { |field| Arrow::Field.new("#{PREFIX}#{field.name}", field.data_type) })
          @filters = @clauses.map { |clause| clause.condition.try { |predicate| RowFilter.new(predicate, @joined_schema) } }
          @updates = @clauses.map { |clause| clause.action == :delete || clause.action == :ignore ? [] of ColumnInfo : assigned(clause) }
          check_source_columns
        end

        # Columns of the table that a clause takes from the source.
        private def assigned(clause : Clause) : Array(ColumnInfo)
          return [] of ColumnInfo if clause.block
          clause.set.each_key { |name| @state.column(name) }
          if names = clause.columns
            return names.map do |name|
              column = @state.column(name)
              source_index?(column) || raise Arrow::SchemaError.new("The source of the merge has no column #{name.inspect}")
              column
            end
          end
          @state.columns.select do |column|
            source_index?(column) && !clause.set.any? { |name, _| @state.column(name).column_id == column.column_id } &&
              (clause.action == :insert || @keys.none? { |key| key.column_id == column.column_id })
          end
        end

        private def source_index?(column : ColumnInfo) : Int32?
          @source_schema.index_of?(column.name) || @source_schema.fields.index { |field| field.name.compare(column.name, case_insensitive: true) == 0 }
        end

        # A misspelled column would be ignored otherwise.
        private def check_source_columns : Nil
          return if @clauses.any?(&.block)
          used = @filters.compact.flat_map(&.columns.to_a)
          @source_schema.fields.each do |field|
            next if @state.column?(field.name) || used.includes?("#{PREFIX}#{field.name}")
            raise Arrow::SchemaError.new("Column #{field.name.inspect} does not exist in DuckLake table #{@state.info.name.inspect}")
          end
        end

        def run : Nil
          source = @source = concat
          updated, inserted = Pending.new, Pending.new
          begin
            index = key_index(source)
            matched = BitArray.new(source.physical_row_count)
            @editor.scan(@state.columns, predicates(index), true) do |batch, live|
              rows = apply(batch, live, source, index, matched, updated)
              @editor.flush(updated) if updated.bytes > 256_i64 * 1024 * 1024
              rows
            end
            @editor.flush(updated)
            insert(source, matched, inserted)
            @editor.flush(inserted, true)
          ensure
            updated.release
            inserted.release
            source.release
          end
        end

        private def concat : Arrow::RecordBatch
          dense = [] of Arrow::RecordBatch
          begin
            @batches.each do |batch|
              raise Arrow::SchemaError.new("All batches of a merge must have the same columns") unless batch.schema.fields.map { |f| {f.name, f.data_type} } == @source_schema.fields.map { |f| {f.name, f.data_type} }
              dense << SQL.dense(batch, @pool)
            end
            Arrow::Kernels.concat_batches(dense, @source_schema, @pool)
          ensure
            dense.each(&.release)
          end
        end

        # Rows of the source by key. Rows with a null key are left out, since they match nothing.
        private def key_index(source : Arrow::RecordBatch) : Hash(Array(Scalar), Array(UInt32))
          arrays = [] of Arrow::ColumnArray
          index = Hash(Array(Scalar), Array(UInt32)).new(initial_capacity: source.physical_row_count)
          begin
            @keys.each do |key|
              position = source_index?(key) || raise Arrow::SchemaError.new("The source of the merge has no key column #{key.name.inspect}")
              arrays << @writer.convert(source[position], key)
            end
            source.physical_row_count.times do |row|
              key = key(arrays, row) || next
              (index[key] ||= [] of UInt32) << row.to_u32
            end
          ensure
            arrays.each(&.release)
          end
          index
        end

        private def key(arrays : Array(Arrow::ColumnArray), row : Int32) : Array(Scalar)?
          values = Array(Scalar).new(arrays.size)
          arrays.each do |array|
            value = Scalars.get(array, row)
            return if value.nil?
            values << Scalars.key(value)
          end
          values
        end

        # Conditions that every row with a match fulfills.
        private def predicates(index : Hash(Array(Scalar), Array(UInt32))) : Array(Arrow::Predicate)
          result = [] of Arrow::Predicate
          return result if @clauses.any?(&.kind.not_matched_by_source?)
          return [Arrow::Predicate.always_false] if index.empty?
          @keys.each_with_index do |key, i|
            type = key.arrow_type
            next unless type.integer? || type.boolean? || type.kind.utf8_view? || type.date? || type.time? || type.kind.timestamp? || key.type == "uuid"
            values = index.keys.map { |parts| SQL.predicate_value(parts[i]) }.uniq!
            if values.size <= MAX_KEY_LIST
              result << Arrow::Predicate.in_list(key.name, values)
            else
              min = values.min_by { |value| SortValue.new(value) }
              max = values.max_by { |value| SortValue.new(value) }
              result << Arrow::Predicate.gte(key.name, min) << Arrow::Predicate.lte(key.name, max)
            end
          end
          result
        end

        # Applies the clauses for rows of the table, and returns the rows to delete.
        private def apply(batch : Arrow::RecordBatch, live : Array(UInt32), source : Arrow::RecordBatch, index : Hash(Array(Scalar), Array(UInt32)), matched : BitArray, updated : Pending) : Array(UInt32)
          keys = @keys.map { |key| batch[@state.columns.index!(key)] }
          pairs = [] of UInt32
          others = [] of UInt32
          alone = [] of UInt32
          live.each do |row|
            found = key(keys, row.to_i).try { |key| index[key]? }
            if found
              found.each do |other|
                matched[other] = true
                pairs << row
                others << other
              end
            else
              alone << row
            end
          end
          deleted = [] of UInt32
          each_action(MergeClauses::Kind::Matched, batch, pairs, source, others) do |clause, i, chosen|
            rows = chosen.map { |pair| pairs[pair] }
            deleted.concat(rows)
            update(clause, i, batch, rows, source, chosen.map { |pair| others[pair] }, updated) if clause.action == :update
          end
          raise DuckLakeError.new("Several rows of the source match one row of DuckLake table #{@state.info.name.inspect}") if deleted.size > 1 && deleted.uniq.size < deleted.size
          each_action(MergeClauses::Kind::NotMatchedBySource, batch, alone, nil, nil) do |clause, i, chosen|
            rows = chosen.map { |pair| alone[pair] }
            deleted.concat(rows)
            update(clause, i, batch, rows, nil, nil, updated) if clause.action == :update
          end
          deleted.sort!
        end

        # Yields each clause of `kind` that does something with the indices of the rows it applies to.
        private def each_action(kind : MergeClauses::Kind, target : Arrow::RecordBatch?, rows : Array(UInt32), source : Arrow::RecordBatch?, others : Array(UInt32)?, & : Clause, Int32, Array(Int32) ->) : Nil
          return if rows.empty? || @clauses.none?(&.kind.== kind)
          joined = @clauses.zip(@filters).any? { |clause, filter| clause.kind == kind && filter } ? join(target, rows, source, others) : nil
          begin
            chosen = Array(Array(Int32)).new(@clauses.size) { [] of Int32 }
            rows.size.times do |row|
              found = @clauses.each_index.find do |c|
                filter = @filters[c]
                @clauses[c].kind == kind && (filter.nil? || filter.matches?(joined.not_nil!, row))
              end
              chosen[found] << row if found
            end
          ensure
            joined.try(&.release)
          end
          @clauses.each_with_index do |clause, c|
            yield clause, c, chosen[c] unless chosen[c].empty? || clause.action == :ignore
          end
        end

        # Returns rows of the table next to rows of the source, with nulls for a side that is missing.
        private def join(target : Arrow::RecordBatch?, rows : Array(UInt32), source : Arrow::RecordBatch?, others : Array(UInt32)?) : Arrow::RecordBatch
          columns = [] of Arrow::ColumnArray
          begin
            side(columns, target, rows, @state.schema)
            side(columns, source, others || rows, @source_schema)
            Arrow::RecordBatch.new(@joined_schema, columns, rows.size)
          rescue ex
            columns.each(&.release)
            raise ex
          end
        end

        private def side(columns : Array(Arrow::ColumnArray), batch : Arrow::RecordBatch?, rows : Array(UInt32), schema : Arrow::Schema) : Nil
          unless batch
            schema.fields.each { |field| columns << SQL.constant(nil, field.data_type, rows.size, @pool) }
            return
          end
          taken = SQL.take(batch, rows, @pool)
          taken.columns.first(schema.size).each { |column| columns << column.retain.as(Arrow::ColumnArray) }
          taken.release
        end

        private def update(clause : Clause, i : Int32, batch : Arrow::RecordBatch, rows : Array(UInt32), source : Arrow::RecordBatch?, others : Array(UInt32)?, updated : Pending) : Nil
          target = @editor.take_table_columns(batch, rows)
          begin
            values = if block = clause.block
                       given = SQL.take(source.not_nil!, others.not_nil!, @pool)
                       begin
                         block.call(target, given)
                       ensure
                         given.release
                       end
                     else
                       values(clause, @updates[i], source, others, rows.size)
                     end
            begin
              updated.add(@editor.replace(target, values), @editor.row_ids(batch, rows))
            ensure
              values.release unless values.same?(target)
            end
          ensure
            target.release
          end
        end

        # Returns the values that a clause takes from the source or sets.
        private def values(clause : Clause, assigned : Array(ColumnInfo), source : Arrow::RecordBatch?, others : Array(UInt32)?, rows : Int32) : Arrow::RecordBatch
          fields = [] of Arrow::Field
          columns = [] of Arrow::ColumnArray
          begin
            if source && others && !assigned.empty?
              taken = SQL.take(source, others, @pool)
              begin
                assigned.each do |column|
                  fields << column.arrow_field.with_nullable(true)
                  columns << @writer.convert(taken[source_index?(column).not_nil!], column)
                end
              ensure
                taken.release
              end
            end
            clause.set.each do |name, value|
              column = @state.column(name)
              field = column.arrow_field.with_nullable(true)
              fields << field
              columns << SQL.constant(value.call(column), field.data_type, rows, @pool)
            end
            Arrow::RecordBatch.new(Arrow::Schema.new(fields), columns, rows)
          rescue ex
            columns.each(&.release)
            raise ex
          end
        end

        private def insert(source : Arrow::RecordBatch, matched : BitArray, inserted : Pending) : Nil
          rows = (0...source.physical_row_count).reject { |row| matched[row] }.map(&.to_u32)
          each_action(MergeClauses::Kind::NotMatched, nil, rows, source, rows) do |clause, i, chosen|
            values = values(clause, @updates[i], source, chosen.map { |row| rows[row] }, chosen.size)
            begin
              inserted.add(@writer.conform([values])[0], [] of Int64)
            ensure
              values.release
            end
          end
        end
      end

      # :nodoc:
      #
      # A value in the order of statistics.
      struct SortValue
        include Comparable(SortValue)

        getter value : Arrow::PredicateValue

        def initialize(@value : Arrow::PredicateValue)
        end

        def <=>(other : SortValue) : Int32
          Scalars.compare(@value, other.value)
        end
      end

      # :nodoc:
      #
      # Returns the selected rows of `batch` without constant columns.
      def self.dense(batch : Arrow::RecordBatch, pool : Arrow::MemoryPool) : Arrow::RecordBatch
        raise Arrow::UnsupportedError.new("Batches with changelog operations cannot be written to DuckLake tables") if batch.changelog?
        compact = batch.filtered? ? Arrow::Kernels.compact(batch, pool) : batch.retain
        return compact if compact.columns.none?(Arrow::ConstantArray)
        columns = [] of Arrow::ColumnArray
        begin
          compact.columns.each { |column| columns << (column.is_a?(Arrow::ConstantArray) ? Arrow::Kernels.materialize_constant(column, pool) : column.retain.as(Arrow::ColumnArray)) }
          Arrow::RecordBatch.new(compact.schema, columns, compact.physical_row_count)
        rescue ex
          columns.each(&.release)
          raise ex
        ensure
          compact.release
        end
      end
    end
  end
end
