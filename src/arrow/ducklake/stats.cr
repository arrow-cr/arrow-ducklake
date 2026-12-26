module Arrow
  module DuckLake
    # Computes per-column `FileColumnStats` (`value_count`, `null_count`, `min_value`, `max_value`)
    # across columnar `Arrow::RecordBatch`es keyed by permanent DuckLake `column_id`,
    # delegating raw-pointer statistics scans to `Arrow::Stats::Collector`.
    #
    # ```
    # rows, col_stats = Arrow::DuckLake::StatsCollector.collect(
    #   data_file_id: 1_i64,
    #   table_id: tbl.table_id,
    #   columns: tbl.columns,
    #   batches: [batch],
    # )
    # ```
    module StatsCollector
      extend self

      # Scans `batches` for every column in `columns` and returns `{total_rows, stats}`
      # where `stats` contains one `FileColumnStats` record per active column, keyed by
      # permanent `ColumnRecord#column_id`.
      #
      # Columns omitted from a batch schema are counted as all-null for those rows.
      #
      # ```
      # total_rows, stats = Arrow::DuckLake::StatsCollector.collect(1_i64, tbl.table_id, tbl.columns, [batch])
      # stats.each { |st| puts "col #{st.column_id}: min=#{st.min_value} max=#{st.max_value}" }
      # ```
      def collect(
        data_file_id : Int64,
        table_id : Int64,
        columns : Array(ColumnRecord),
        batches : Array(Arrow::RecordBatch),
      ) : {Int64, Array(FileColumnStats)}
        schema = Arrow::Schema.new(columns.map(&.to_arrow_field))
        table_stats = Arrow::Stats::Collector.collect(schema, batches)
        total_rows = table_stats.row_count

        all_match_schema = batches.all? { |b| b.row_count == 0 || b.schema == schema }

        stats = Array(FileColumnStats).new(columns.size)
        columns.each do |c|
          st = table_stats[c.column_name]
          if all_match_schema
            vc = total_rows
            nc = st.null_count
          else
            present_rows = 0_i64
            batches.each do |batch|
              rows = batch.row_count
              next if rows == 0
              present_rows += rows.to_i64 if batch.schema.index_of?(c.column_name)
            end
            vc = present_rows > 0_i64 ? present_rows : total_rows
            nc = present_rows > 0_i64 ? st.null_count : total_rows
          end

          stats << FileColumnStats.new(
            data_file_id: data_file_id,
            table_id: table_id,
            column_id: c.column_id,
            value_count: vc,
            null_count: nc,
            min_value: format_stat_value(st.min, c),
            max_value: format_stat_value(st.max, c),
          )
        end

        {total_rows, stats}
      end

      private def format_stat_value(val : Arrow::PredicateValue, column : ColumnRecord) : String?
        case val
        when Nil
          nil
        when String
          val
        when Bytes
          nil
        when Int128
          scale = Types.to_arrow_type(column.column_type).decimal_scale
          digits = val.abs.to_s.rjust(scale + 1, '0')
          text = scale > 0 ? digits.insert(digits.size - scale, '.') : digits
          val < 0 ? "-#{text}" : text
        else
          val.to_s
        end
      end
    end
  end
end
