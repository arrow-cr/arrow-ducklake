module Arrow
  module DuckLake
    module SQL
      # :nodoc:
      #
      # Orders rows by the sort keys of their table.
      #
      # Sorting only makes statistics more selective. Keys that are expressions other than a
      # column, which only DuckDB can evaluate, end the order at that point.
      module Sorter
        extend self

        def sort(rows : RowSet, state : TableState, pool : Arrow::MemoryPool) : RowSet
          keys = columns(state)
          return rows if keys.empty? || rows.rows < 2 || rows.rows > UInt32::MAX
          batch = Arrow::Kernels.concat_batches(rows.batches, state.schema, pool)
          begin
            arrays = keys.map { |index, _| batch[index] }
            order = Array(UInt32).new(batch.physical_row_count, &.to_u32)
            values = arrays.map { |array| Array(Scalar).new(array.length) { |i| Scalars.get(array, i) } }
            sorted = order.sort do |a, b|
              result = 0
              keys.each_with_index do |(_, key), i|
                result = compare(values[i][a], values[i][b], key)
                break unless result == 0
              end
              result == 0 ? a <=> b : result
            end
            return rows if sorted == order
            ids = rows.row_ids.try(&.flatten)
            snapshots = rows.snapshots.try(&.flatten)
            result = SQL.take(batch, sorted, pool)
            RowSet.new([result], ids.try { |list| [sorted.map { |i| list[i] }] }, snapshots.try { |list| [sorted.map { |i| list[i] }] })
          ensure
            batch.release
          end
        end

        private def columns(state : TableState) : Array({Int32, SortKey})
          result = [] of {Int32, SortKey}
          state.sort_keys.each do |key|
            name = key.expression.strip
            name = name[1..-2].gsub("\"\"", '"') if name.size > 1 && name.starts_with?('"') && name.ends_with?('"')
            index = state.columns.index { |column| column.name.compare(name, case_insensitive: true) == 0 }
            break unless index
            result << {index, key}
          end
          result
        end

        private def compare(a : Scalar, b : Scalar, key : SortKey) : Int32
          return 0 if a.nil? && b.nil?
          return key.nulls_first ? -1 : 1 if a.nil?
          return key.nulls_first ? 1 : -1 if b.nil?
          result = Scalars.compare(a, b)
          key.descending ? -result : result
        end
      end
    end
  end
end
