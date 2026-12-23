require "sync"
require "wait_group"

module Arrow
  module DuckLake
    # Cached immutable Parquet footer metadata + derived `Arrow::Schema` for a DuckLake data file.
    struct CachedParquetMeta
      getter metadata : Arrow::Parquet::FileMetaData
      getter schema : Arrow::Schema

      def initialize(@metadata : Arrow::Parquet::FileMetaData, @schema : Arrow::Schema)
      end
    end

    # Thread-safe cache of immutable Parquet `FileMetaData` keyed by `{path, expected_size}`.
    class ParquetMetaCache
      @lock = Sync::RWLock.new
      @entries = Hash({String, Int64}, CachedParquetMeta).new

      def get(path : String, size : Int64) : CachedParquetMeta?
        @lock.read { @entries[{path, size}]? }
      end

      def put(path : String, size : Int64, entry : CachedParquetMeta) : CachedParquetMeta
        @lock.write { @entries[{path, size}] = entry }
      end

      def clear : Nil
        @lock.write { @entries.clear }
      end
    end

    # Reusable per-worker scratch buffers for direct Parquet file reads and decoding.
    class ScanScratch
      MAX_RETAINED_BYTES = 4 * 1024 * 1024

      getter reader : Arrow::Parquet::Reader::Scratch
      property read_buf : Bytes

      def initialize
        @reader = Arrow::Parquet::Reader::Scratch.new
        @read_buf = Bytes.empty
      end

      def ensure_read_buf(size : Int32) : Bytes
        if @read_buf.size < size
          cap = Math.max(size, @read_buf.size * 2)
          @read_buf = Bytes.new(cap)
        end
        @read_buf[0, size]
      end

      def trim_oversized : Nil
        if @read_buf.size > MAX_RETAINED_BYTES
          @read_buf = Bytes.empty
        end
        if @reader.comp_buf.size > MAX_RETAINED_BYTES
          @reader.comp_buf = Bytes.empty
        end
        if @reader.decomp_buf.size > MAX_RETAINED_BYTES
          @reader.decomp_buf = Bytes.empty
        end
      end

      def close : Nil
        @reader.close
      end
    end

    # Thread-safe bounded pool of `ScanScratch` instances.
    module ParquetScratchPool
      extend self

      MAX_POOLED = 32
      @@mutex = Sync::Mutex.new
      @@pool = Array(ScanScratch).new(MAX_POOLED)

      def acquire : ScanScratch
        @@mutex.synchronize do
          @@pool.pop?
        end || ScanScratch.new
      end

      def release(sc : ScanScratch) : Nil
        sc.trim_oversized
        kept = @@mutex.synchronize do
          if @@pool.size < MAX_POOLED
            @@pool << sc
            true
          else
            false
          end
        end
        sc.close unless kept
      end
    end

    # Fast single-open whole-file read helper for small/medium Parquet files.
    module FastParquetIO
      extend self

      MAX_WHOLE_FILE_BYTES = 8_i64 * 1024 * 1024

      def try_read_whole_file(
        store : ::ObjectStore,
        full_path : String,
        expected_size : Int64,
        scratch : ScanScratch,
        narrow_projection : Bool,
      ) : {Bytes, Bool}
        if store.is_a?(::ObjectStore::MemoryObjectStore)
          return {store.get(full_path), true}
        end

        return {Bytes.empty, false} if narrow_projection
        return {Bytes.empty, false} if expected_size > MAX_WHOLE_FILE_BYTES

        {% if flag?(:unix) %}
          if store.is_a?(::ObjectStore::LocalObjectStore) && !store.io_pool_active?
            fs_path = store.resolve(full_path)
            fd = LibC.open(fs_path, LibC::O_RDONLY)
            if fd < 0
              if Errno.value == Errno::ENOENT
                raise ::ObjectStore::NotFoundError.new("Object not found in LocalObjectStore: #{full_path.inspect}")
              end
              raise File::Error.from_errno("Error opening file", file: fs_path)
            end
            begin
              if LibC.fstat(fd, out st) != 0
                raise File::Error.from_errno("Error stating file", file: fs_path)
              end
              size = st.st_size.to_i64
              return {Bytes.empty, false} if size > MAX_WHOLE_FILE_BYTES
              return {Bytes.empty, true} if size <= 0_i64

              sz = size.to_i32
              dst = scratch.ensure_read_buf(sz)
              ptr = dst.to_unsafe
              total = 0
              while total < sz
                n = LibC.read(fd, (ptr + total).as(Void*), (sz - total).to_u64)
                if n < 0
                  next if Errno.value == Errno::EINTR
                  raise File::Error.from_errno("Error reading file", file: fs_path)
                end
                break if n == 0
                total += n.to_i32
              end
              return {dst[0, total], true}
            ensure
              LibC.close(fd)
            end
          end
        {% end %}

        {Bytes.empty, false}
      end
    end

    {% if flag?(:execution_context) %}
      # Lazily initialized shared parallel execution context for multi-file
      # DuckLake Parquet scans under `-Dexecution_context`.
      module ParallelScanContext
        extend self

        @@mutex = Sync::Mutex.new
        @@ctx = Atomic(Fiber::ExecutionContext::Parallel?).new(nil)

        def resolve : Fiber::ExecutionContext::Parallel?
          caller_ctx = Fiber::ExecutionContext.current
          if caller_ctx.is_a?(Fiber::ExecutionContext::Parallel) && caller_ctx.capacity > 1
            return caller_ctx
          end
          return nil unless caller_ctx == Fiber::ExecutionContext.default
          max_workers = Math.min(Fiber::ExecutionContext.default_workers_count, 16)
          return nil if max_workers <= 1

          if existing = @@ctx.get(:acquire)
            return existing
          end
          @@mutex.synchronize do
            if existing = @@ctx.get(:acquire)
              return existing
            end
            ctx = Fiber::ExecutionContext::Parallel.new("arrow-ducklake-scan", maximum: max_workers).tap(&.scale_up)
            @@ctx.set(ctx, :release)
            ctx
          end
        end
      end
    {% end %}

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

    # Internal shared Parquet decoding, schema-evolution mapping, and sorted
    # positional-delete filtering helpers for `ScanStream` and `ParallelScanStream`.
    module ScanHelpers
      extend self

      def load_metadata_from_io(
        io : IO,
        path : String,
        expected_size : Int64,
        meta_cache : ParquetMetaCache?,
      ) : {Arrow::Parquet::FileMetaData, Arrow::Schema}
        if cache = meta_cache
          if cached = cache.get(path, expected_size)
            return {cached.metadata, cached.schema}
          end
          meta = Arrow::Parquet::Reader.read_metadata(io)
          entry = CachedParquetMeta.new(meta, meta.to_arrow_schema)
          cache.put(path, expected_size, entry)
          {entry.metadata, entry.schema}
        else
          meta = Arrow::Parquet::Reader.read_metadata(io)
          {meta, meta.to_arrow_schema}
        end
      end

      def resolve_file_col_index(
        dl_col : ColumnRecord,
        df : DataFileRecord,
        file_schema : Arrow::Schema,
        all_column_versions : Array(ColumnRecord),
      ) : Int32?
        hist_name : String? = nil
        all_column_versions.each do |cv|
          if cv.column_id == dl_col.column_id && cv.visible_at?(df.begin_snapshot)
            hist_name = cv.column_name
            break
          end
        end

        (hist_name ? file_schema.index_of?(hist_name) : nil) ||
          file_schema.index_of?(dl_col.column_name)
      end

      def build_out_to_file_map(
        out_indices : Array(Int32),
        columns : Array(ColumnRecord),
        df : DataFileRecord,
        file_schema : Arrow::Schema,
        all_column_versions : Array(ColumnRecord),
      ) : {Array(Int32?), Bool}
        map = Array(Int32?).new(out_indices.size)
        any_present = false
        out_indices.each do |tbl_idx|
          dl_col = columns[tbl_idx]
          if fidx = resolve_file_col_index(dl_col, df, file_schema, all_column_versions)
            map << fidx
            any_present = true
          else
            map << nil
          end
        end
        {map, any_present}
      end

      def rewrite_predicates_for_file(
        predicates : Array(Arrow::Parquet::RowGroupPredicate),
        columns : Array(ColumnRecord),
        df : DataFileRecord,
        file_schema : Arrow::Schema,
        all_column_versions : Array(ColumnRecord),
      ) : Array(Arrow::Parquet::RowGroupPredicate)
        return predicates if predicates.empty?
        name_map = Hash(String, String).new(initial_capacity: columns.size)
        columns.each do |dl_col|
          if fidx = resolve_file_col_index(dl_col, df, file_schema, all_column_versions)
            name_map[dl_col.column_name] = file_schema[fidx].name
          end
        end
        FilePruner.rewrite_for_file(predicates, name_map)
      end

      def load_deleted_positions(
        store : ::ObjectStore,
        dels : Array(DeleteFileRecord),
        pool : Arrow::MemoryPool,
      ) : Array(Int64)?
        return nil if dels.empty?
        positions : Array(Int64)? = nil
        unsorted = false
        last_pos = Int64::MIN

        dels.each do |del|
          raw = store.get_if_exists(del.path)
          next unless raw
          del_batches = Arrow::Parquet::Reader.read_all(IO::Memory.new(raw, writable: false), pool: pool)
          begin
            del_batches.each do |db|
              pos_idx = db.schema.index_of?("pos") || db.schema.index_of?("row_id")
              next unless pos_idx
              col = db[pos_idx]
              next unless col.is_a?(Arrow::Int64Array)
              rows = db.row_count
              next if rows == 0
              arr = (positions ||= Array(Int64).new(rows))
              sel = db.selection
              has_nulls = !col.validity.nil? && col.null_count > 0
              ptr = col.values_ptr

              if sel.nil? && !has_nulls
                i = 0
                while i < rows
                  p = ptr[i]
                  if p <= last_pos
                    unsorted = true
                  else
                    last_pos = p
                  end
                  arr << p
                  i += 1
                end
              else
                rows.times do |li|
                  pi = sel ? sel[li].to_i32 : li
                  next if has_nulls && col.null?(pi)
                  p = ptr[pi]
                  if p <= last_pos
                    unsorted = true
                  else
                    last_pos = p
                  end
                  arr << p
                end
              end
            end
          ensure
            del_batches.each(&.release)
          end
        end

        if arr = positions
          return nil if arr.empty?
          if unsorted
            arr.sort!
            arr.uniq!
          end
        end
        positions
      end

      def active_row_groups_for(
        io : IO,
        df : DataFileRecord,
        meta : Arrow::Parquet::FileMetaData,
        file_schema : Arrow::Schema,
        file_preds : Array(Arrow::Parquet::RowGroupPredicate),
        bloom_cache : Arrow::Parquet::BloomFilterCache?,
        metrics : Arrow::Parquet::ReadMetrics?,
        metrics_lock : Sync::Mutex? = nil,
      ) : Array({Int32, Int64})
        rgs = Array({Int32, Int64}).new(meta.row_groups.size)
        row_offset = 0_i64
        meta.row_groups.each_with_index do |rg, rg_idx|
          unless file_preds.empty?
            pruned, via_bloom = Arrow::Parquet::RowGroupPruner.prune_row_group(rg, file_schema, file_preds) do |col_idx|
              if cache = bloom_cache
                cache.fetch(df.path, rg_idx, col_idx) { Arrow::Parquet::Reader.read_bloom_filter(io, rg.columns[col_idx]) }
              else
                Arrow::Parquet::Reader.read_bloom_filter(io, rg.columns[col_idx])
              end
            end
            if pruned
              if m = metrics
                if lk = metrics_lock
                  lk.synchronize do
                    m.row_groups_pruned += 1
                    m.bloom_pruned += 1 if via_bloom
                  end
                else
                  m.row_groups_pruned += 1
                  m.bloom_pruned += 1 if via_bloom
                end
              end
              row_offset += rg.num_rows
              next
            end
          end

          rgs << {rg_idx, row_offset}
          row_offset += rg.num_rows
        end
        rgs
      end

      def decode_row_group(
        io : IO,
        rg : Arrow::Parquet::RowGroupMeta,
        file_schema : Arrow::Schema,
        out_schema : Arrow::Schema,
        out_to_file_idx : Array(Int32?),
        pool : Arrow::MemoryPool,
        reader_scratch : Arrow::Parquet::Reader::Scratch,
      ) : Arrow::RecordBatch
        row_count = rg.num_rows.to_i32
        cols = Array(Arrow::ColumnArray).new(out_schema.size)
        begin
          out_schema.fields.each_with_index do |field, out_i|
            if fi = out_to_file_idx[out_i]
              ff = file_schema[fi]
              read_field = if ff.data_type != field.data_type &&
                              ff.data_type.kind == field.data_type.kind &&
                              ff.data_type.time_unit == field.data_type.time_unit
                             Arrow::Field.new(ff.name, field.data_type, nullable: ff.nullable?)
                           else
                             ff
                           end
              cols << Arrow::Parquet::Reader.read_column_chunk(io, rg.columns[fi], read_field, pool, reader_scratch)
            else
              cols << Types.null_array(field.data_type, row_count, pool)
            end
          end
          Arrow::RecordBatch.new(out_schema, cols, row_count, nil)
        rescue ex
          cols.each(&.release)
          raise ex
        end
      end

      # Returns `{start_idx, end_idx}` range into sorted `deleted_positions` for
      # `[rg_start_row, rg_start_row + rg_rows)`, or `nil` if no rows in this RG are deleted.
      def deleted_range_for_rg(
        deleted_positions : Array(Int64)?,
        rg_start_row : Int64,
        rg_rows : Int64,
      ) : {Int32, Int32}?
        return nil unless deleted_positions && !deleted_positions.empty?
        rg_end = rg_start_row + rg_rows
        start_idx = deleted_positions.bsearch_index { |p| p >= rg_start_row }
        return nil unless start_idx
        dptr = deleted_positions.to_unsafe
        dlen = deleted_positions.size
        return nil if dptr[start_idx] >= rg_end

        end_idx = start_idx + 1
        while end_idx < dlen && dptr[end_idx] < rg_end
          end_idx += 1
        end
        {start_idx, end_idx}
      end

      def filter_deleted_rows_sorted(
        src : Arrow::RecordBatch,
        deleted_positions : Array(Int64),
        start_idx : Int32,
        end_idx : Int32,
        rg_start_row : Int64,
        pool : Arrow::MemoryPool,
      ) : Arrow::RecordBatch
        nrows = src.row_count
        del_in_rg = end_idx - start_idx
        surviving = nrows - del_in_rg

        buf = Arrow::AlignedBuffer.allocate(surviving.to_i64 * sizeof(UInt32).to_i64, pool: pool, zero: false)
        sel : Arrow::SelectionVector? = nil
        cols = Array(Arrow::ColumnArray).new(src.column_count)
        begin
          out_ptr = buf.data_ptr.as(Pointer(UInt32))
          dptr = deleted_positions.to_unsafe
          out_i = 0
          cursor = 0
          di = start_idx
          while di < end_idx
            del_local = (dptr[di] - rg_start_row).to_i32
            while cursor < del_local
              out_ptr[out_i] = cursor.to_u32
              out_i += 1
              cursor += 1
            end
            cursor = del_local + 1
            di += 1
          end
          while cursor < nrows
            out_ptr[out_i] = cursor.to_u32
            out_i += 1
            cursor += 1
          end

          sel = Arrow::SelectionVector.new(buf, out_i)
          src.columns.each do |col|
            cols << Arrow::Kernels.take(col, sel, pool)
          end
          Arrow::RecordBatch.new(src.schema, cols, out_i)
        rescue ex
          cols.each(&.release)
          buf.release unless sel
          raise ex
        ensure
          sel.try(&.release)
        end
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
      @meta_cache : ParquetMetaCache?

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
        @meta_cache : ParquetMetaCache? = nil,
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
        parallel : Bool = true,
      ) : Arrow::BatchStream
        if @active_files.empty?
          return Arrow::ArrayBatchStream.new(@schema)
        end

        {% if flag?(:execution_context) %}
          if parallel && @active_files.size >= 2 && @limit.nil?
            if pctx = ParallelScanContext.resolve
              return ParallelScanStream.spawn(
                store: @store,
                out_schema: @schema,
                full_schema: @full_schema,
                columns: @columns,
                all_column_versions: @all_column_versions,
                active_files: @active_files,
                delete_files: @delete_files,
                projection: @projection,
                predicates: @predicates,
                pool: pool,
                bloom_cache: bloom_cache,
                metrics: metrics,
                meta_cache: @meta_cache,
                pctx: pctx,
              )
            end
          end
        {% end %}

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
          meta_cache: @meta_cache,
        )
      end

      def read_batches(
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        bloom_cache : Arrow::Parquet::BloomFilterCache? = nil,
        metrics : Arrow::Parquet::ReadMetrics? = nil,
        parallel : Bool = true,
      ) : Array(Arrow::RecordBatch)
        open_stream(pool: pool, bloom_cache: bloom_cache, metrics: metrics, parallel: parallel).collect_batches
      end
    end

    # Pull-based `Arrow::BatchStream` streaming row groups across a planned set of
    # DuckLake Parquet files with column-ID schema evolution alignment, typed null-fill,
    # row-group + Bloom-filter pruning, sorted positional delete-file filtering, and row limits.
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
      @meta_cache : ParquetMetaCache?

      @scratch : ScanScratch?
      @narrow_projection : Bool
      @file_idx : Int32 = 0
      @emitted : Int64 = 0_i64
      @closed : Bool = false

      # Current file iteration state
      @current_df : DataFileRecord? = nil
      @current_io : IO? = nil
      @current_owned_io : Bool = false
      @current_meta : Arrow::Parquet::FileMetaData? = nil
      @current_file_schema : Arrow::Schema? = nil
      @current_out_map : Array(Int32?)? = nil
      @current_deleted : Array(Int64)? = nil
      @current_rgs : Array({Int32, Int64}) = [] of {Int32, Int64}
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
        @meta_cache : ParquetMetaCache? = nil,
      )
        @schema = out_schema
        @out_indices = projection || (0...@full_schema.size).to_a
        @scratch = ParquetScratchPool.acquire
        @narrow_projection = if proj = projection
                               proj.size * 2 < @full_schema.size
                             else
                               false
                             end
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
            df = @current_df.not_nil!
            deleted = @current_deleted
            total = df.record_count
            if deleted && !deleted.empty?
              if range = ScanHelpers.deleted_range_for_rg(deleted, 0_i64, df.record_count)
                total -= (range[1] - range[0]).to_i64
              end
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
          if (meta = @current_meta) && @current_rg_pos < @current_rgs.size
            rg_idx, rg_row_offset = @current_rgs[@current_rg_pos]
            @current_rg_pos += 1

            rg = meta.row_groups[rg_idx]
            rg_rows = rg.num_rows
            deleted = @current_deleted
            del_range = ScanHelpers.deleted_range_for_rg(deleted, rg_row_offset, rg_rows)
            if del_range && (del_range[1] - del_range[0]).to_i64 >= rg_rows
              close_current_file if @current_rg_pos >= @current_rgs.size
              next
            end

            io = @current_io.not_nil!
            file_schema = @current_file_schema.not_nil!
            out_map = @current_out_map.not_nil!
            sc = @scratch.not_nil!

            batch = ScanHelpers.decode_row_group(io, rg, file_schema, @schema, out_map, @pool, sc.reader)
            @metrics.try { |m| m.row_groups_read += 1 }

            if del_range && deleted
              filtered = ScanHelpers.filter_deleted_rows_sorted(batch, deleted, del_range[0], del_range[1], rg_row_offset, @pool)
              batch.release
              batch = filtered
              if batch.empty?
                batch.release
                close_current_file if @current_rg_pos >= @current_rgs.size
                next
              end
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
            close_current_file if @current_rg_pos >= @current_rgs.size
            return batch
          end

          close_current_file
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
        if sc = @scratch
          @scratch = nil
          ParquetScratchPool.release(sc)
        end
      end

      private def close_current_file : Nil
        if io = @current_io
          io.close if @current_owned_io
          @current_io = nil
          @current_owned_io = false
        end
        @current_df = nil
        @current_meta = nil
        @current_file_schema = nil
        @current_out_map = nil
        @current_deleted = nil
        @current_rgs.clear
        @current_rg_pos = 0
        @current_null_pending = false
      end

      private def prepare_file(df : DataFileRecord) : Nil
        sc = @scratch.not_nil!
        raw, loaded = FastParquetIO.try_read_whole_file(@store, df.path, df.file_size_bytes, sc, @narrow_projection)
        io : IO = if loaded
          IO::Memory.new(raw, writable: false)
        else
          @current_owned_io = true
          @store.open_read_io(df.path)
        end
        @current_io = io
        @current_df = df

        meta, file_schema = ScanHelpers.load_metadata_from_io(io, df.path, df.file_size_bytes, @meta_cache)
        out_map, any_present = ScanHelpers.build_out_to_file_map(@out_indices, @columns, df, file_schema, @all_column_versions)

        dels = @delete_files[df.data_file_id]? || [] of DeleteFileRecord
        deleted_positions = ScanHelpers.load_deleted_positions(@store, dels, @pool)
        @current_deleted = deleted_positions

        unless any_present
          @current_null_pending = df.record_count > 0_i64
          return
        end

        file_preds = ScanHelpers.rewrite_predicates_for_file(@predicates, @columns, df, file_schema, @all_column_versions)
        rgs = ScanHelpers.active_row_groups_for(io, df, meta, file_schema, file_preds, @bloom_cache, @metrics)
        if rgs.empty?
          close_current_file
          return
        end

        @current_meta = meta
        @current_file_schema = file_schema
        @current_out_map = out_map
        @current_rgs = rgs
        @current_rg_pos = 0
      rescue ex
        close_current_file
        raise ex
      end
    end

    {% if flag?(:execution_context) %}
      # Multi-worker parallel `Arrow::BatchStream` decoding multiple DuckLake Parquet
      # files concurrently across `Fiber::ExecutionContext::Parallel` while emitting
      # batches in deterministic `file_order` with leak-free early close.
      class ParallelScanStream
        include Arrow::BatchStream

        private alias Message = Arrow::RecordBatch | Exception

        getter schema : Arrow::Schema

        @file_channels : Array(Channel(Message))
        @cur_file_idx : Int32 = 0
        @cancelled : Atomic(Bool)
        @done : WaitGroup
        @closed = Atomic(Bool).new(false)

        def self.spawn(
          store : ::ObjectStore,
          out_schema : Arrow::Schema,
          full_schema : Arrow::Schema,
          columns : Array(ColumnRecord),
          all_column_versions : Array(ColumnRecord),
          active_files : Array(DataFileRecord),
          delete_files : Hash(Int64, Array(DeleteFileRecord)),
          projection : Array(Int32)?,
          predicates : Array(Arrow::Parquet::RowGroupPredicate),
          pool : Arrow::MemoryPool,
          bloom_cache : Arrow::Parquet::BloomFilterCache?,
          metrics : Arrow::Parquet::ReadMetrics?,
          meta_cache : ParquetMetaCache?,
          pctx : Fiber::ExecutionContext::Parallel,
        ) : ParallelScanStream
          worker_count = Math.min(active_files.size, Math.min(pctx.capacity, 16))
          file_channels = Array(Channel(Message)).new(active_files.size) { Channel(Message).new(8) }
          done = WaitGroup.new(worker_count)
          cancelled = Atomic(Bool).new(false)
          out_indices = projection || (0...full_schema.size).to_a
          narrow_projection = projection ? (projection.size * 2 < full_schema.size) : false
          metrics_lock = metrics ? Sync::Mutex.new : nil

          next_idx = Atomic(Int32).new(0)
          has_error = Atomic(Int32).new(0)

          stream = new(out_schema, file_channels, cancelled, done)

          worker_count.times do
            pctx.spawn do
              sc = ParquetScratchPool.acquire
              begin
                loop do
                  break if cancelled.get
                  idx = next_idx.add(1)
                  break if idx >= active_files.size

                  ch = file_channels[idx]
                  begin
                    df = active_files[idx]
                    raw, loaded = FastParquetIO.try_read_whole_file(store, df.path, df.file_size_bytes, sc, narrow_projection)
                    io : IO = loaded ? IO::Memory.new(raw, writable: false) : store.open_read_io(df.path)
                    begin
                      meta, file_schema = ScanHelpers.load_metadata_from_io(io, df.path, df.file_size_bytes, meta_cache)
                      out_map, any_present = ScanHelpers.build_out_to_file_map(out_indices, columns, df, file_schema, all_column_versions)
                      dels = delete_files[df.data_file_id]? || [] of DeleteFileRecord
                      deleted_positions = ScanHelpers.load_deleted_positions(store, dels, pool)

                      unless any_present
                        total = df.record_count
                        if deleted_positions && !deleted_positions.empty?
                          if range = ScanHelpers.deleted_range_for_rg(deleted_positions, 0_i64, df.record_count)
                            total -= (range[1] - range[0]).to_i64
                          end
                        end
                        if total > 0_i64
                          batch = Types.null_batch(out_schema, total.to_i32, pool)
                          send_batch(ch, cancelled, batch)
                        end
                        next
                      end

                      file_preds = ScanHelpers.rewrite_predicates_for_file(predicates, columns, df, file_schema, all_column_versions)
                      rgs = ScanHelpers.active_row_groups_for(io, df, meta, file_schema, file_preds, bloom_cache, metrics, metrics_lock)
                      next if rgs.empty?

                      rgs.each do |(rg_idx, rg_row_offset)|
                        break if cancelled.get
                        rg = meta.row_groups[rg_idx]
                        rg_rows = rg.num_rows
                        del_range = ScanHelpers.deleted_range_for_rg(deleted_positions, rg_row_offset, rg_rows)
                        next if del_range && (del_range[1] - del_range[0]).to_i64 >= rg_rows

                        batch = ScanHelpers.decode_row_group(io, rg, file_schema, out_schema, out_map, pool, sc.reader)
                        if m = metrics
                          metrics_lock.not_nil!.synchronize { m.row_groups_read += 1 }
                        end

                        if del_range && deleted_positions
                          filtered = ScanHelpers.filter_deleted_rows_sorted(batch, deleted_positions, del_range[0], del_range[1], rg_row_offset, pool)
                          batch.release
                          batch = filtered
                          if batch.empty?
                            batch.release
                            next
                          end
                        end

                        break unless send_batch(ch, cancelled, batch)
                      end
                    ensure
                      io.close unless loaded
                    end
                  rescue ex
                    if has_error.swap(1) == 0
                      begin
                        ch.send(ex)
                      rescue Channel::ClosedError
                      end
                      cancelled.set(true)
                    end
                    break
                  ensure
                    ch.close
                  end
                end
              ensure
                ParquetScratchPool.release(sc)
                done.done
              end
            end
          end

          pctx.scale_up(to: Math.min(pctx.capacity, worker_count))

          stream
        end

        private def self.send_batch(
          ch : Channel(Message),
          cancelled : Atomic(Bool),
          batch : Arrow::RecordBatch,
        ) : Bool
          if cancelled.get
            batch.release
            return false
          end
          begin
            ch.send(batch)
            true
          rescue Channel::ClosedError
            batch.release
            false
          end
        end

        def initialize(
          @schema : Arrow::Schema,
          @file_channels : Array(Channel(Message)),
          @cancelled : Atomic(Bool),
          @done : WaitGroup,
        )
        end

        def next_batch : Arrow::RecordBatch?
          return nil if @closed.get

          while @cur_file_idx < @file_channels.size
            msg = @file_channels[@cur_file_idx].receive?
            if msg.nil?
              @cur_file_idx += 1
              next
            end

            case msg
            when Exception
              close
              raise msg
            when Arrow::RecordBatch
              return msg
            end
          end

          close
          nil
        end

        def close : Nil
          prev = @closed.swap(true)
          return if prev

          @cancelled.set(true)
          @file_channels.each do |ch|
            ch.close
            while (queued = ch.receive?)
              queued.release if queued.is_a?(Arrow::RecordBatch)
            end
          end
          @done.wait
          # Drain any race-window items after workers exited
          @file_channels.each do |ch|
            while (queued = ch.receive?)
              queued.release if queued.is_a?(Arrow::RecordBatch)
            end
          end
        end
      end
    {% end %}
  end
end
