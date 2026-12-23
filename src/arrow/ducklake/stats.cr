module Arrow
  module DuckLake
    # Computes per-column `FileColumnStats` (`value_count`, `null_count`, `min_value`, `max_value`)
    # across columnar `Arrow::RecordBatch`es keyed by permanent DuckLake `column_id`
    # using zero-allocation raw-pointer scans.
    module StatsCollector
      extend self

      @[AlwaysInline]
      private def compare_raw_bytes(p1 : Pointer(UInt8), l1 : Int32, p2 : Pointer(UInt8), l2 : Int32) : Int32
        min_len = l1 < l2 ? l1 : l2
        if min_len > 0
          b1 = p1[0]
          b2 = p2[0]
          return b1.to_i32 - b2.to_i32 if b1 != b2
          if min_len > 1
            c = Arrow::AlignedLibC.memcmp((p1 + 1).as(Void*), (p2 + 1).as(Void*), (min_len - 1).to_u64)
            return c if c != 0
          end
        end
        l1 <=> l2
      end

      def collect(
        data_file_id : Int64,
        table_id : Int64,
        columns : Array(ColumnRecord),
        batches : Array(Arrow::RecordBatch),
      ) : {Int64, Array(FileColumnStats)}
        total_rows = 0_i64
        col_by_name = Hash(String, ColumnRecord).new(initial_capacity: columns.size)
        columns.each { |c| col_by_name[c.column_name] = c }

        value_counts = Hash(Int64, Int64).new(0_i64)
        null_counts = Hash(Int64, Int64).new(0_i64)
        int_mins = Hash(Int64, Int64).new
        int_maxs = Hash(Int64, Int64).new
        uint_mins = Hash(Int64, UInt64).new
        uint_maxs = Hash(Int64, UInt64).new
        flt_mins = Hash(Int64, Float64).new
        flt_maxs = Hash(Int64, Float64).new
        bool_mins = Hash(Int64, Bool).new
        bool_maxs = Hash(Int64, Bool).new
        str_mins = Hash(Int64, String).new
        str_maxs = Hash(Int64, String).new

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
            when Arrow::Int64Array
              mn, mx, found, nc = scan_int_col(col, rows, sel, has_nulls)
              if found
                int_mins[cid] = mn if !int_mins.has_key?(cid) || mn < int_mins[cid]
                int_maxs[cid] = mx if !int_maxs.has_key?(cid) || mx > int_maxs[cid]
              end
            when Arrow::Int32Array
              mn, mx, found, nc = scan_int_col(col, rows, sel, has_nulls)
              if found
                int_mins[cid] = mn if !int_mins.has_key?(cid) || mn < int_mins[cid]
                int_maxs[cid] = mx if !int_maxs.has_key?(cid) || mx > int_maxs[cid]
              end
            when Arrow::Int16Array
              mn, mx, found, nc = scan_int_col(col, rows, sel, has_nulls)
              if found
                int_mins[cid] = mn if !int_mins.has_key?(cid) || mn < int_mins[cid]
                int_maxs[cid] = mx if !int_maxs.has_key?(cid) || mx > int_maxs[cid]
              end
            when Arrow::Int8Array
              mn, mx, found, nc = scan_int_col(col, rows, sel, has_nulls)
              if found
                int_mins[cid] = mn if !int_mins.has_key?(cid) || mn < int_mins[cid]
                int_maxs[cid] = mx if !int_maxs.has_key?(cid) || mx > int_maxs[cid]
              end
            when Arrow::UInt64Array
              mn, mx, found, nc = scan_uint_col(col, rows, sel, has_nulls)
              if found
                uint_mins[cid] = mn if !uint_mins.has_key?(cid) || mn < uint_mins[cid]
                uint_maxs[cid] = mx if !uint_maxs.has_key?(cid) || mx > uint_maxs[cid]
              end
            when Arrow::UInt32Array
              mn, mx, found, nc = scan_uint_col(col, rows, sel, has_nulls)
              if found
                uint_mins[cid] = mn if !uint_mins.has_key?(cid) || mn < uint_mins[cid]
                uint_maxs[cid] = mx if !uint_maxs.has_key?(cid) || mx > uint_maxs[cid]
              end
            when Arrow::UInt16Array
              mn, mx, found, nc = scan_uint_col(col, rows, sel, has_nulls)
              if found
                uint_mins[cid] = mn if !uint_mins.has_key?(cid) || mn < uint_mins[cid]
                uint_maxs[cid] = mx if !uint_maxs.has_key?(cid) || mx > uint_maxs[cid]
              end
            when Arrow::UInt8Array
              mn, mx, found, nc = scan_uint_col(col, rows, sel, has_nulls)
              if found
                uint_mins[cid] = mn if !uint_mins.has_key?(cid) || mn < uint_mins[cid]
                uint_maxs[cid] = mx if !uint_maxs.has_key?(cid) || mx > uint_maxs[cid]
              end
            when Arrow::Float64Array
              mn, mx, found, nc = scan_float_col(col, rows, sel, has_nulls)
              if found
                flt_mins[cid] = mn if !flt_mins.has_key?(cid) || mn < flt_mins[cid]
                flt_maxs[cid] = mx if !flt_maxs.has_key?(cid) || mx > flt_maxs[cid]
              end
            when Arrow::Float32Array
              mn, mx, found, nc = scan_float_col(col, rows, sel, has_nulls)
              if found
                flt_mins[cid] = mn if !flt_mins.has_key?(cid) || mn < flt_mins[cid]
                flt_maxs[cid] = mx if !flt_maxs.has_key?(cid) || mx > flt_maxs[cid]
              end
            when Arrow::BooleanArray
              has_t = false
              has_f = false
              if sel.nil? && !has_nulls
                tc = col.true_count
                has_t = tc > 0
                has_f = tc < rows
              else
                rows.times do |li|
                  pi = sel ? sel[li].to_i32 : li
                  if has_nulls && col.null?(pi)
                    nc += 1_i64
                  elsif col.raw_value(pi)
                    has_t = true
                  else
                    has_f = true
                  end
                end
              end
              if has_f
                bool_mins[cid] = false
                bool_maxs[cid] = false unless bool_maxs.has_key?(cid)
              end
              if has_t
                bool_maxs[cid] = true
                bool_mins[cid] = true unless bool_mins.has_key?(cid)
              end
            when Arrow::Utf8ViewArray
              has_v = false
              min_ptr = Pointer(UInt8).null
              min_len = 0
              max_ptr = Pointer(UInt8).null
              max_len = 0
              vptr = col.views_ptr
              buf_ptrs = col.data_buffers.map(&.data_ptr)
              bptrs = buf_ptrs.to_unsafe

              if sel.nil? && !has_nulls
                i = 0
                while i < rows
                  vp = vptr + i
                  slen = vp.value.length
                  src = if slen <= Arrow::StringView::INLINE_MAX_LEN
                          vp.as(Pointer(UInt8)) + 4
                        else
                          bptrs[vp.value.buffer_index] + vp.value.buffer_offset
                        end
                  if !has_v
                    min_ptr = src; min_len = slen
                    max_ptr = src; max_len = slen
                    has_v = true
                  elsif compare_raw_bytes(src, slen, min_ptr, min_len) < 0
                    min_ptr = src; min_len = slen
                  elsif compare_raw_bytes(src, slen, max_ptr, max_len) > 0
                    max_ptr = src; max_len = slen
                  end
                  i += 1
                end
              else
                rows.times do |li|
                  pi = sel ? sel[li].to_i32 : li
                  if has_nulls && col.null?(pi)
                    nc += 1_i64
                    next
                  end
                  vp = vptr + pi
                  slen = vp.value.length
                  src = if slen <= Arrow::StringView::INLINE_MAX_LEN
                          vp.as(Pointer(UInt8)) + 4
                        else
                          bptrs[vp.value.buffer_index] + vp.value.buffer_offset
                        end
                  if !has_v
                    min_ptr = src; min_len = slen
                    max_ptr = src; max_len = slen
                    has_v = true
                  elsif compare_raw_bytes(src, slen, min_ptr, min_len) < 0
                    min_ptr = src; min_len = slen
                  elsif compare_raw_bytes(src, slen, max_ptr, max_len) > 0
                    max_ptr = src; max_len = slen
                  end
                end
              end

              if has_v
                min_s = String.new(Bytes.new(min_ptr, min_len))
                max_s = (max_ptr == min_ptr && max_len == min_len) ? min_s : String.new(Bytes.new(max_ptr, max_len))
                str_mins[cid] = min_s if !str_mins.has_key?(cid) || min_s < str_mins[cid]
                str_maxs[cid] = max_s if !str_maxs.has_key?(cid) || max_s > str_maxs[cid]
              end
            else
              if has_nulls
                if sel.nil?
                  nc = col.null_count.to_i64
                else
                  rows.times do |li|
                    nc += 1_i64 if col.null?(sel[li].to_i32)
                  end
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

      private def scan_int_col(col, rows : Int32, sel : Arrow::SelectionVector?, has_nulls : Bool) : {Int64, Int64, Bool, Int64}
        ptr = col.values_ptr
        if sel.nil? && !has_nulls
          return {0_i64, 0_i64, false, 0_i64} if rows == 0
          mn = ptr[0].to_i64
          mx = mn
          i = 1
          while i < rows
            v = ptr[i].to_i64
            if v < mn
              mn = v
            elsif v > mx
              mx = v
            end
            i += 1
          end
          return {mn, mx, true, 0_i64}
        end

        has_v = false
        mn = 0_i64
        mx = 0_i64
        nc = 0_i64
        rows.times do |li|
          pi = sel ? sel[li].to_i32 : li
          if has_nulls && col.null?(pi)
            nc += 1_i64
            next
          end
          v = ptr[pi].to_i64
          if !has_v
            mn = v; mx = v; has_v = true
          elsif v < mn
            mn = v
          elsif v > mx
            mx = v
          end
        end
        {mn, mx, has_v, nc}
      end

      private def scan_uint_col(col, rows : Int32, sel : Arrow::SelectionVector?, has_nulls : Bool) : {UInt64, UInt64, Bool, Int64}
        ptr = col.values_ptr
        if sel.nil? && !has_nulls
          return {0_u64, 0_u64, false, 0_i64} if rows == 0
          mn = ptr[0].to_u64
          mx = mn
          i = 1
          while i < rows
            v = ptr[i].to_u64
            if v < mn
              mn = v
            elsif v > mx
              mx = v
            end
            i += 1
          end
          return {mn, mx, true, 0_i64}
        end

        has_v = false
        mn = 0_u64
        mx = 0_u64
        nc = 0_i64
        rows.times do |li|
          pi = sel ? sel[li].to_i32 : li
          if has_nulls && col.null?(pi)
            nc += 1_i64
            next
          end
          v = ptr[pi].to_u64
          if !has_v
            mn = v; mx = v; has_v = true
          elsif v < mn
            mn = v
          elsif v > mx
            mx = v
          end
        end
        {mn, mx, has_v, nc}
      end

      private def scan_float_col(col, rows : Int32, sel : Arrow::SelectionVector?, has_nulls : Bool) : {Float64, Float64, Bool, Int64}
        ptr = col.values_ptr
        has_v = false
        mn = 0.0
        mx = 0.0
        nc = 0_i64
        if sel.nil? && !has_nulls
          i = 0
          while i < rows
            v = ptr[i].to_f64
            unless v.nan?
              if !has_v
                mn = v; mx = v; has_v = true
              elsif v < mn
                mn = v
              elsif v > mx
                mx = v
              end
            end
            i += 1
          end
          return {mn, mx, has_v, 0_i64}
        end

        rows.times do |li|
          pi = sel ? sel[li].to_i32 : li
          if has_nulls && col.null?(pi)
            nc += 1_i64
            next
          end
          v = ptr[pi].to_f64
          next if v.nan?
          if !has_v
            mn = v; mx = v; has_v = true
          elsif v < mn
            mn = v
          elsif v > mx
            mx = v
          end
        end
        {mn, mx, has_v, nc}
      end
    end
  end
end
