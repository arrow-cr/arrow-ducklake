module Arrow
  module DuckLake
    # Computes per-column `FileColumnStats` (`value_count`, `null_count`, `min_value`, `max_value`)
    # across columnar `Arrow::RecordBatch`es keyed by permanent DuckLake `column_id`.
    module StatsCollector
      extend self

      def collect(
        data_file_id : Int64,
        table_id : Int64,
        columns : Array(ColumnRecord),
        batches : Array(Arrow::RecordBatch),
      ) : {Int64, Array(FileColumnStats)}
        total_rows = 0_i64
        col_by_name = {} of String => ColumnRecord
        columns.each { |c| col_by_name[c.column_name] = c }

        value_counts = Hash(Int64, Int64).new(0_i64)
        null_counts = Hash(Int64, Int64).new(0_i64)
        int_mins = {} of Int64 => Int64
        int_maxs = {} of Int64 => Int64
        uint_mins = {} of Int64 => UInt64
        uint_maxs = {} of Int64 => UInt64
        flt_mins = {} of Int64 => Float64
        flt_maxs = {} of Int64 => Float64
        bool_mins = {} of Int64 => Bool
        bool_maxs = {} of Int64 => Bool
        str_mins = {} of Int64 => String
        str_maxs = {} of Int64 => String

        batches.each do |batch|
          rows = batch.row_count
          next if rows == 0
          total_rows += rows.to_i64
          sel = batch.selection

          batch.schema.fields.each_with_index do |field, col_idx|
            dl_col = col_by_name[field.name]?
            next unless dl_col
            cid = dl_col.column_id
            col = batch[col_idx]
            value_counts[cid] += rows.to_i64
            has_nulls = !col.validity.nil? && col.null_count > 0

            nc = 0_i64
            case col
            when Arrow::Int8Array, Arrow::Int16Array, Arrow::Int32Array, Arrow::Int64Array
              rows.times do |li|
                pi = sel ? sel[li].to_i32 : li
                if has_nulls && col.null?(pi)
                  nc += 1_i64
                  next
                end
                v = col.raw_value(pi).to_i64
                int_mins[cid] = v if !int_mins.has_key?(cid) || v < int_mins[cid]
                int_maxs[cid] = v if !int_maxs.has_key?(cid) || v > int_maxs[cid]
              end
            when Arrow::UInt8Array, Arrow::UInt16Array, Arrow::UInt32Array, Arrow::UInt64Array
              rows.times do |li|
                pi = sel ? sel[li].to_i32 : li
                if has_nulls && col.null?(pi)
                  nc += 1_i64
                  next
                end
                v = col.raw_value(pi).to_u64
                uint_mins[cid] = v if !uint_mins.has_key?(cid) || v < uint_mins[cid]
                uint_maxs[cid] = v if !uint_maxs.has_key?(cid) || v > uint_maxs[cid]
              end
            when Arrow::Float32Array, Arrow::Float64Array
              rows.times do |li|
                pi = sel ? sel[li].to_i32 : li
                if has_nulls && col.null?(pi)
                  nc += 1_i64
                  next
                end
                v = col.raw_value(pi).to_f64
                next if v.nan?
                flt_mins[cid] = v if !flt_mins.has_key?(cid) || v < flt_mins[cid]
                flt_maxs[cid] = v if !flt_maxs.has_key?(cid) || v > flt_maxs[cid]
              end
            when Arrow::BooleanArray
              rows.times do |li|
                pi = sel ? sel[li].to_i32 : li
                if has_nulls && col.null?(pi)
                  nc += 1_i64
                  next
                end
                v = col.raw_value(pi)
                bool_mins[cid] = v if !bool_mins.has_key?(cid) || (!v && bool_mins[cid])
                bool_maxs[cid] = v if !bool_maxs.has_key?(cid) || (v && !bool_maxs[cid])
              end
            when Arrow::Utf8ViewArray
              rows.times do |li|
                pi = sel ? sel[li].to_i32 : li
                if has_nulls && col.null?(pi)
                  nc += 1_i64
                  next
                end
                v = String.new(col.raw_bytes(pi))
                str_mins[cid] = v if !str_mins.has_key?(cid) || v < str_mins[cid]
                str_maxs[cid] = v if !str_maxs.has_key?(cid) || v > str_maxs[cid]
              end
            else
              if has_nulls
                rows.times do |li|
                  pi = sel ? sel[li].to_i32 : li
                  nc += 1_i64 if col.null?(pi)
                end
              end
            end

            null_counts[cid] += nc
          end
        end

        stats = Array(FileColumnStats).new(columns.size)
        columns.each do |c|
          cid = c.column_id
          vc = value_counts[cid]? || total_rows
          nc = null_counts[cid]? || (value_counts.has_key?(cid) ? 0_i64 : total_rows)
          min_s : String? = int_mins[cid]?.try(&.to_s) ||
            uint_mins[cid]?.try(&.to_s) ||
            flt_mins[cid]?.try(&.to_s) ||
            bool_mins[cid]?.try(&.to_s) ||
            str_mins[cid]?
          max_s : String? = int_maxs[cid]?.try(&.to_s) ||
            uint_maxs[cid]?.try(&.to_s) ||
            flt_maxs[cid]?.try(&.to_s) ||
            bool_maxs[cid]?.try(&.to_s) ||
            str_maxs[cid]?
          stats << FileColumnStats.new(
            data_file_id: data_file_id,
            table_id: table_id,
            column_id: cid,
            value_count: vc,
            null_count: nc,
            min_value: min_s,
            max_value: max_s,
          )
        end

        {total_rows, stats}
      end
    end
  end
end
