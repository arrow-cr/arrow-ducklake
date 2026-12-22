module Arrow
  module DuckLake
    # Per-column statistics aggregated across active data files at a snapshot.
    struct ColumnStatistics
      getter null_count : Int64
      getter min_value : String?
      getter max_value : String?

      def initialize(
        @null_count : Int64 = 0_i64,
        @min_value : String? = nil,
        @max_value : String? = nil,
      )
      end
    end

    # Aggregated table-level statistics at a DuckLake snapshot.
    struct TableStatistics
      getter row_count : Int64
      getter total_byte_size : Int64
      getter file_count : Int32
      getter column_statistics : Hash(String, ColumnStatistics)

      def initialize(
        @row_count : Int64,
        @total_byte_size : Int64,
        @file_count : Int32,
        @column_statistics : Hash(String, ColumnStatistics) = {} of String => ColumnStatistics,
      )
      end

      def column(name : String) : ColumnStatistics?
        @column_statistics[name]?
      end
    end

    # Planned snapshot scan over a DuckLake table after file-level min/max
    # statistics pruning (`FilePruner`). Opens Parquet files lazily when
    # `#open_stream` or `#read_batches` is called.
    class ScanPlan
      struct FileTask
        getter data_file : DataFileRecord
        getter delete_files : Array(DeleteFileRecord)
        getter metadata : Arrow::Parquet::FileMetaData
        getter file_schema : Arrow::Schema
        getter read_file_indices : Array(Int32)
        getter out_to_file_col : Array(Int32?)
        getter file_predicates : Array(Arrow::Parquet::RowGroupPredicate)
        getter? needs_adaptation : Bool

        def initialize(
          @data_file : DataFileRecord,
          @delete_files : Array(DeleteFileRecord),
          @metadata : Arrow::Parquet::FileMetaData,
          @file_schema : Arrow::Schema,
          @read_file_indices : Array(Int32),
          @out_to_file_col : Array(Int32?),
          @file_predicates : Array(Arrow::Parquet::RowGroupPredicate),
          @needs_adaptation : Bool,
        )
        end
      end

      getter store : ::ObjectStore
      getter table_name : String
      getter snapshot_id : Int64
      getter full_schema : Arrow::Schema
      getter schema : Arrow::Schema
      getter active_files : Array(DataFileRecord)
      getter pruned_files : Int32
      getter delete_files : Hash(Int64, Array(DeleteFileRecord))
      getter projection : Array(Int32)?
      getter predicates : Array(Arrow::Parquet::RowGroupPredicate)
      getter limit : Int64?

      @columns : Array(ColumnRecord)
      @all_column_versions : Array(ColumnRecord)

      def initialize(
        @store : ::ObjectStore,
        @table_name : String,
        @snapshot_id : Int64,
        @full_schema : Arrow::Schema,
        @columns : Array(ColumnRecord),
        @all_column_versions : Array(ColumnRecord),
        @active_files : Array(DataFileRecord),
        @pruned_files : Int32,
        @delete_files : Hash(Int64, Array(DeleteFileRecord)) = {} of Int64 => Array(DeleteFileRecord),
        @projection : Array(Int32)? = nil,
        predicates : Array(Arrow::Parquet::RowGroupPredicate) = [] of Arrow::Parquet::RowGroupPredicate,
        @limit : Int64? = nil,
      )
        @predicates = predicates.dup
        @schema = if proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end
      end

      def open_stream(
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        bloom_cache : Arrow::Parquet::BloomFilterCache? = nil,
        metrics : Arrow::Parquet::ReadMetrics? = nil,
      ) : Arrow::BatchStream
        ScanStream.new(
          store: @store,
          out_schema: @schema,
          full_schema: @full_schema,
          columns: @columns,
          all_column_versions: @all_column_versions,
          active_files: @active_files,
          delete_files: @delete_files,
          projection: @projection,
          predicates: @predicates,
          limit: @limit,
          pool: pool,
          bloom_cache: bloom_cache,
          metrics: metrics,
        )
      end

      def read_batches(
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        bloom_cache : Arrow::Parquet::BloomFilterCache? = nil,
        metrics : Arrow::Parquet::ReadMetrics? = nil,
      ) : Array(Arrow::RecordBatch)
        open_stream(pool: pool, bloom_cache: bloom_cache, metrics: metrics).collect_batches
      end
    end

    # Pull-based `Arrow::BatchStream` streaming row groups across a planned set of
    # DuckLake Parquet files with column-ID schema evolution alignment, typed null-fill,
    # row-group + Bloom-filter pruning, positional delete-file filtering, and row limits.
    class ScanStream
      include Arrow::BatchStream

      getter schema : Arrow::Schema

      @store : ::ObjectStore
      @full_schema : Arrow::Schema
      @columns : Array(ColumnRecord)
      @all_column_versions : Array(ColumnRecord)
      @active_files : Array(DataFileRecord)
      @delete_files : Hash(Int64, Array(DeleteFileRecord))
      @out_indices : Array(Int32)
      @predicates : Array(Arrow::Parquet::RowGroupPredicate)
      @limit : Int64?
      @pool : Arrow::MemoryPool
      @bloom_cache : Arrow::Parquet::BloomFilterCache?
      @metrics : Arrow::Parquet::ReadMetrics?

      @scratch : Arrow::Parquet::Reader::Scratch
      @file_idx : Int32 = 0
      @emitted : Int64 = 0_i64
      @closed : Bool = false

      # Current file iteration state
      @current_task : ScanPlan::FileTask? = nil
      @current_io : IO? = nil
      @current_deleted : Set(Int64)? = nil
      @current_rgs : Array({Int32, Int64}) = [] of {Int32, Int64} # {rg_idx, rg_row_offset}
      @current_rg_pos : Int32 = 0
      @current_null_pending : Bool = false

      def initialize(
        @store : ::ObjectStore,
        out_schema : Arrow::Schema,
        @full_schema : Arrow::Schema,
        @columns : Array(ColumnRecord),
        @all_column_versions : Array(ColumnRecord),
        @active_files : Array(DataFileRecord),
        @delete_files : Hash(Int64, Array(DeleteFileRecord)),
        projection : Array(Int32)?,
        @predicates : Array(Arrow::Parquet::RowGroupPredicate),
        @limit : Int64?,
        @pool : Arrow::MemoryPool,
        @bloom_cache : Arrow::Parquet::BloomFilterCache?,
        @metrics : Arrow::Parquet::ReadMetrics?,
      )
        @schema = out_schema
        @out_indices = projection || (0...@full_schema.size).to_a
        @scratch = Arrow::Parquet::Reader::Scratch.new
      end

      def next_batch : Arrow::RecordBatch?
        return nil if @closed

        loop do
          if lim = @limit
            if @emitted >= lim
              close
              return nil
            end
          end

          # Emit synthesized null batch for a file where none of the projected
          # columns existed yet (all added via later schema evolution).
          if @current_null_pending
            @current_null_pending = false
            task = @current_task.not_nil!
            deleted = @current_deleted
            total = task.data_file.record_count
            if deleted && !deleted.empty?
              total -= deleted.count { |pos| pos >= 0_i64 && pos < task.data_file.record_count }.to_i64
            end
            close_current_file
            next if total <= 0_i64
            count = if lim = @limit
                      Math.min(total, lim - @emitted).to_i32
                    else
                      total.to_i32
                    end
            next if count <= 0
            batch = Types.null_batch(@schema, count, @pool)
            @emitted += count.to_i64
            return batch
          end

          # Decode next surviving row group from the currently open file
          if task = @current_task
            if @current_rg_pos < @current_rgs.size
              rg_idx, rg_row_offset = @current_rgs[@current_rg_pos]
              @current_rg_pos += 1

              rg_rows = task.metadata.row_groups[rg_idx].num_rows
              deleted = @current_deleted
              local_deleted : Set(Int32)? = nil
              if deleted && !deleted.empty?
                rg_end = rg_row_offset + rg_rows
                set = Set(Int32).new
                deleted.each do |pos|
                  if pos >= rg_row_offset && pos < rg_end
                    set << (pos - rg_row_offset).to_i32
                  end
                end
                # Skip decoding row group altogether if all its rows are deleted
                next if set.size.to_i64 >= rg_rows
                local_deleted = set unless set.empty?
              end

              io = @current_io ||= @store.open_read_io(task.data_file.path)
              file_proj = (task.read_file_indices == (0...task.file_schema.size).to_a) ? nil : task.read_file_indices
              batch = Arrow::Parquet::Reader.read_row_group(io, task.metadata, rg_idx, file_proj, @pool, @scratch)
              @metrics.try { |m| m.row_groups_read += 1 }

              if ld = local_deleted
                filtered = filter_deleted_rows(batch, ld)
                batch.release
                batch = filtered
                if batch.empty?
                  batch.release
                  next
                end
              end

              if task.needs_adaptation?
                adapted = adapt_batch(batch, task.out_to_file_col)
                batch.release
                batch = adapted
              end

              if lim = @limit
                rem = (lim - @emitted).to_i32
                if rem <= 0
                  batch.release
                  close
                  return nil
                end
                if batch.row_count > rem
                  sliced = batch.slice(0, rem)
                  batch.release
                  batch = sliced
                end
              end

              @emitted += batch.row_count.to_i64
              return batch
            else
              close_current_file
            end
          end

          # Advance to the next active data file
          if @file_idx >= @active_files.size
            close
            return nil
          end

          df = @active_files[@file_idx]
          @file_idx += 1
          prepare_file(df)
        end
      end

      def close : Nil
        return if @closed
        @closed = true
        close_current_file
        @scratch.close
      end

      private def close_current_file : Nil
        if io = @current_io
          @current_io = nil
          io.close
        end
        @current_task = nil
        @current_deleted = nil
        @current_rgs.clear
        @current_rg_pos = 0
        @current_null_pending = false
      end

      private def prepare_file(df : DataFileRecord) : Nil
        meta = Arrow::Parquet::Reader.read_metadata(@store, df.path)
        file_schema = meta.to_arrow_schema

        # Resolve each output column against the Parquet file's schema using
        # DuckLake's permanent `column_id` (supporting column renames across snapshots).
        read_file_indices = [] of Int32
        out_to_file_col = Array(Int32?).new(@out_indices.size)
        needs_adapt = false

        @out_indices.each_with_index do |tbl_idx, out_pos|
          dl_col = @columns[tbl_idx]
          file_col_idx = resolve_file_col_index(dl_col, df, file_schema)
          if file_col_idx
            local_pos = read_file_indices.index(file_col_idx)
            unless local_pos
              local_pos = read_file_indices.size
              read_file_indices << file_col_idx
            end
            out_to_file_col << local_pos
            if file_schema[file_col_idx].name != @schema[out_pos].name ||
               file_schema[file_col_idx].data_type != @schema[out_pos].data_type ||
               local_pos != out_pos
              needs_adapt = true
            end
          else
            out_to_file_col << nil
            needs_adapt = true
          end
        end

        # Build current_column_name -> file_column_name map across ALL active table columns
        # so predicates on non-projected or renamed columns can still prune Parquet row groups!
        name_map = {} of String => String
        @columns.each do |dl_col|
          if fidx = resolve_file_col_index(dl_col, df, file_schema)
            name_map[dl_col.column_name] = file_schema[fidx].name
          end
        end
        file_preds = FilePruner.rewrite_for_file(@predicates, name_map)

        dels = @delete_files[df.data_file_id]? || [] of DeleteFileRecord
        deleted_positions = load_deleted_positions(dels)

        task = ScanPlan::FileTask.new(
          data_file: df,
          delete_files: dels,
          metadata: meta,
          file_schema: file_schema,
          read_file_indices: read_file_indices,
          out_to_file_col: out_to_file_col,
          file_predicates: file_preds,
          needs_adaptation: needs_adapt,
        )
        @current_task = task
        @current_deleted = deleted_positions

        if read_file_indices.empty?
          @current_null_pending = df.record_count > 0_i64
          return
        end

        # Plan surviving row groups using Parquet min/max stats and Bloom filters
        @current_rgs.clear
        @current_rg_pos = 0
        row_offset = 0_i64
        meta.row_groups.each_with_index do |rg, rg_idx|
          unless file_preds.empty?
            pruned, via_bloom = Arrow::Parquet::RowGroupPruner.prune_row_group(rg, file_schema, file_preds) do |col_idx|
              if cache = @bloom_cache
                cache.fetch(df.path, rg_idx, col_idx) { Arrow::Parquet::Reader.read_bloom_filter(@store, df.path, rg.columns[col_idx]) }
              else
                Arrow::Parquet::Reader.read_bloom_filter(@store, df.path, rg.columns[col_idx])
              end
            end
            if pruned
              @metrics.try do |m|
                m.row_groups_pruned += 1
                m.bloom_pruned += 1 if via_bloom
              end
              row_offset += rg.num_rows
              next
            end
          end

          @current_rgs << {rg_idx, row_offset}
          row_offset += rg.num_rows
        end
      end

      private def resolve_file_col_index(
        dl_col : ColumnRecord,
        df : DataFileRecord,
        file_schema : Arrow::Schema,
      ) : Int32?
        hist_name = @all_column_versions.find do |cv|
          cv.column_id == dl_col.column_id && cv.visible_at?(df.begin_snapshot)
        end.try(&.column_name)

        (hist_name ? file_schema.index_of?(hist_name) : nil) ||
          file_schema.index_of?(dl_col.column_name)
      end

      private def load_deleted_positions(dels : Array(DeleteFileRecord)) : Set(Int64)?
        return nil if dels.empty?
        positions : Set(Int64)? = nil
        dels.each do |del|
          next unless @store.exists?(del.path)
          del_batches = Arrow::Parquet::Reader.read_all(@store, del.path, pool: @pool)
          begin
            del_batches.each do |db|
              pos_idx = db.schema.index_of?("pos") || db.schema.index_of?("row_id")
              next unless pos_idx
              col = db[pos_idx]
              next unless col.is_a?(Arrow::Int64Array)
              set = (positions ||= Set(Int64).new)
              rows = db.row_count
              sel = db.selection
              rows.times do |li|
                pi = sel ? sel[li].to_i32 : li
                next if col.null?(pi)
                set << col.raw_value(pi)
              end
            end
          ensure
            del_batches.each(&.release)
          end
        end
        positions
      end

      private def filter_deleted_rows(
        src : Arrow::RecordBatch,
        local_deleted : Set(Int32),
      ) : Arrow::RecordBatch
        nrows = src.row_count
        keep = Array(UInt32).new(Math.max(nrows - local_deleted.size, 0))
        nrows.times do |i|
          keep << i.to_u32 unless local_deleted.includes?(i)
        end
        sel = Arrow::SelectionVector.from_indices(keep, pool: @pool)
        cols = Array(Arrow::ColumnArray).new(src.column_count)
        begin
          src.columns.each do |col|
            cols << Arrow::Kernels.take(col, sel, @pool)
          end
          Arrow::RecordBatch.new(src.schema, cols, keep.size)
        rescue ex
          cols.each(&.release)
          raise ex
        ensure
          sel.release
        end
      end

      private def adapt_batch(
        src : Arrow::RecordBatch,
        out_to_file_col : Array(Int32?),
      ) : Arrow::RecordBatch
        nrows = src.physical_row_count
        cols = Array(Arrow::ColumnArray).new(@schema.size)
        begin
          @schema.fields.each_with_index do |field, i|
            if src_idx = out_to_file_col[i]
              cols << src[src_idx].retain
            else
              cols << Types.null_array(field.data_type, nrows, @pool)
            end
          end
          sel = src.selection.try(&.retain)
          Arrow::RecordBatch.new(@schema, cols, nrows, sel)
        rescue ex
          cols.each(&.release)
          raise ex
        end
      end
    end
  end
end
