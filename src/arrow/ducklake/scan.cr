module Arrow
  module DuckLake
    # :nodoc:
    alias CachedParquetMeta = Arrow::Dataset::CachedParquetMeta
    # Shared Parquet footer metadata cache (`Arrow::Dataset::ParquetMetaCache`)
    # reused across DuckLake scans to avoid repeated footer reads.
    alias ParquetMetaCache = Arrow::Dataset::ParquetMetaCache
    # :nodoc:
    alias ScanScratch = Arrow::Dataset::ScanScratch
    # :nodoc:
    alias ParquetScratchPool = Arrow::Dataset::ParquetScratchPool
    # :nodoc:
    alias FastParquetIO = Arrow::Dataset::FastParquetIO
    {% if flag?(:execution_context) %}
      # :nodoc:
      alias ParallelScanContext = Arrow::Dataset::ParallelScanContext
    {% end %}

    # Per-column statistics aggregated across active data files at a snapshot.
    #
    # ```
    # stats = tbl.statistics
    # if col = stats.column("amount")
    #   puts "nulls=#{col.null_count} min=#{col.min_value} max=#{col.max_value}"
    # end
    # ```
    struct ColumnStatistics
      # Total number of null values across active data files for this column, or `nil` if unknown.
      getter null_count : Int64?
      # String-encoded minimum non-null value across active data files, or `nil` if unknown.
      getter min_value : String?
      # String-encoded maximum non-null value across active data files, or `nil` if unknown.
      getter max_value : String?

      # Creates aggregated column statistics with `null_count`, `min_value`, and `max_value`.
      def initialize(
        @null_count : Int64? = 0_i64,
        @min_value : String? = nil,
        @max_value : String? = nil,
      )
      end
    end

    # Aggregated table-level statistics at a DuckLake snapshot.
    #
    # ```
    # stats = tbl.statistics
    # puts "rows=#{stats.row_count} bytes=#{stats.total_byte_size} files=#{stats.file_count}"
    # ```
    struct TableStatistics
      # Total row count across all active data files (before positional deletes).
      getter row_count : Int64
      # Total storage size in bytes across all active data files.
      getter total_byte_size : Int64
      # Number of active data files at the snapshot.
      getter file_count : Int32
      # Map of column name to aggregated `ColumnStatistics`.
      getter column_statistics : Hash(String, ColumnStatistics)

      # Creates aggregated table-level statistics for a snapshot.
      def initialize(
        @row_count : Int64,
        @total_byte_size : Int64,
        @file_count : Int32,
        @column_statistics : Hash(String, ColumnStatistics) = {} of String => ColumnStatistics,
      )
      end

      # Returns the `ColumnStatistics` for `name`, or `nil` if the column is absent.
      def column(name : String) : ColumnStatistics?
        @column_statistics[name]?
      end
    end

    # Planned snapshot scan over a DuckLake table after file-level min/max
    # statistics pruning (`FilePruner`). Implements `Arrow::Dataset::ScanPlan`
    # and delegates Parquet file I/O, column-ID rename mapping, row-group &
    # Bloom-filter pruning, materialized positional deletes, and optional
    # order-preserving parallel execution to `Arrow::Dataset::ParquetScanPlan`.
    #
    # ```
    # plan = tbl.plan_scan(
    #   columns: ["id", "revenue"],
    #   predicates: [Arrow::Predicate.gt("revenue", 100.0)],
    # )
    # puts plan.describe
    # batches = plan.read_batches(pool: pool)
    # batches.each(&.release)
    # ```
    class ScanPlan
      include Arrow::Dataset::ScanPlan

      # Backing `ObjectStore` holding the table's Parquet data and delete files.
      getter store : ::ObjectStore
      # Qualified `"schema.table"` display name for diagnostics and plan descriptions.
      getter table_name : String
      # Snapshot ID pinned for this scan plan.
      getter snapshot_id : Int64
      # Full table `Arrow::Schema` at `#snapshot_id` before column projection.
      getter full_schema : Arrow::Schema
      # Output `Arrow::Schema` produced by the scan (projected if `#projection` is set).
      getter schema : Arrow::Schema
      # Active `DataFileRecord`s surviving file-level statistics pruning.
      getter active_files : Array(DataFileRecord)
      # Number of active data files skipped by `FilePruner`.
      getter pruned_files : Int32
      # Active positional `DeleteFileRecord`s keyed by `data_file_id`.
      getter delete_files : Hash(Int64, Array(DeleteFileRecord))
      # Optional zero-based column indices selected from `#full_schema`.
      getter projection : Array(Int32)?
      # Normalized `Arrow::Predicate` filters pushed down to row-group and row filtering.
      getter predicates : Array(Arrow::Predicate)
      # Optional maximum number of rows to emit across the scan.
      getter limit : Int64?

      @columns : Array(ColumnRecord)
      @all_column_versions : Array(ColumnRecord)
      @meta_cache : ParquetMetaCache?
      @metrics : Arrow::Stats::ReadMetrics?
      @bloom_cache : Arrow::Stats::BloomFilterCache?
      @parquet_plan : Arrow::Dataset::ParquetScanPlan? = nil
      @parquet_plan_by_id : Arrow::Dataset::ParquetScanPlan? = nil

      # Creates a `ScanPlan` over the surviving `active_files` and associated
      # `delete_files` at `snapshot_id`. Typically constructed via `Table#plan_scan`.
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
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        @limit : Int64? = nil,
        @meta_cache : ParquetMetaCache? = nil,
        @metrics : Arrow::Stats::ReadMetrics? = nil,
        @bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
      )
        @predicates = predicates.dup
        @schema = if proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end
      end

      # Returns the number of surviving data files scheduled to be read.
      def file_count : Int32
        @active_files.size
      end

      # Opens an `Arrow::BatchStream` executing this plan with Parquet pushdown,
      # column-ID rename resolution, and positional delete filtering.
      #
      # ```
      # stream = plan.open_stream(pool: pool)
      # while batch = stream.next_batch
      #   puts batch.row_count
      #   batch.release
      # end
      # ```
      def open_stream(
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
        parallel : Bool = true,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
      ) : Arrow::BatchStream
        plan = needs_column_ids? ? parquet_plan_by_id : parquet_plan
        stream = begin
          plan.open_stream(
            pool: pool,
            cancellation: cancellation,
            parallel: parallel,
            metrics: metrics || @metrics,
            bloom_cache: bloom_cache || @bloom_cache,
          )
        rescue ex : ::ObjectStore::NotFoundError | Arrow::Dataset::MissingFileError
          raise NotFoundError.new("DuckLake file is missing: #{ex.message}", cause: ex)
        rescue ex : ::ObjectStore::Error | IO::Error
          raise StorageError.new("DuckLake cannot read a data file: #{ex.message}", cause: ex)
        end
        ScanStream.new(stream, @schema, pool)
      end

      # Writes a human-readable summary of the scan plan to `io`.
      def describe(io : IO) : Nil
        parquet_plan.describe(io)
      end

      # Returns a human-readable summary string describing the planned scan.
      def describe : String
        parquet_plan.describe
      end

      private def parquet_plan : Arrow::Dataset::ParquetScanPlan
        @parquet_plan ||= build_parquet_plan(@full_schema, build_parquet_tasks, @predicates)
      end

      private def build_parquet_plan(schema : Arrow::Schema, tasks : Array(Arrow::Dataset::ParquetFileTask), predicates : Array(Arrow::Predicate)) : Arrow::Dataset::ParquetScanPlan
        Arrow::Dataset::ParquetScanPlan.new(
          store: @store,
          full_schema: schema,
          files: tasks,
          pruned_files: @pruned_files,
          projection: @projection,
          predicates: predicates,
          limit: @limit,
          meta_cache: @meta_cache,
          bloom_cache: @bloom_cache,
          metrics: @metrics,
          delete_mode: Arrow::Dataset::DeleteMode::Materialize,
          preserve_order: true,
          label: "DuckLakeScan(#{@table_name}@#{@snapshot_id})",
        )
      end

      private def build_parquet_tasks : Array(Arrow::Dataset::ParquetFileTask)
        versions_by_id = build_renamed_column_versions
        tasks = Array(Arrow::Dataset::ParquetFileTask).new(@active_files.size)

        @active_files.each do |df|
          col_mapping : Hash(String, String)? = nil
          if vmap = versions_by_id
            @columns.each do |dl_col|
              if versions = vmap[dl_col.column_id]?
                versions.each do |cv|
                  if cv.visible_at?(df.begin_snapshot)
                    if cv.column_name != dl_col.column_name
                      (col_mapping ||= Hash(String, String).new)[dl_col.column_name] = cv.column_name
                    end
                    break
                  end
                end
              end
            end
          end

          del_paths = delete_paths_for(df)
          tasks << Arrow::Dataset::ParquetFileTask.new(
            path: df.path,
            size: df.file_size_bytes,
            row_count: df.record_count,
            column_mapping: col_mapping,
            delete_file_paths: del_paths,
          )
        end

        tasks
      end

      # Pre-indexes historical column versions by `column_id` only if any active
      # column was ever renamed, keeping the common no-rename path allocation-free.
      private def delete_paths_for(file : DataFileRecord) : Array({String, Int64})?
        dels = @delete_files[file.data_file_id]?
        return if dels.nil? || dels.empty?
        dels.map { |d| {d.path, d.file_size_bytes} }
      end

      # The scan resolves columns by name. That is ambiguous once a name has belonged to
      # several columns, and it knows no defaults for columns missing from a file.
      private def needs_column_ids? : Bool
        return true if @columns.any? { |c| seconds?(c) }
        ids = @columns.to_h { |c| {c.column_name, c.column_id} }
        return true if @all_column_versions.any? { |v| (id = ids[v.column_name]?) && id != v.column_id }
        with_default = @columns.select(&.initial_default)
        !with_default.empty? && @active_files.any? { |f| with_default.any? { |c| column_at(c, f).nil? } }
      end

      # Parquet has no seconds, so files hold milliseconds.
      private def seconds?(column : ColumnRecord) : Bool
        type = Types.to_arrow_type(column.column_type)
        type.kind.timestamp? && type.time_unit == Arrow::TimeUnit::Second
      end

      private def stored_type(column : ColumnRecord) : Arrow::DataType
        type = Types.to_arrow_type(column.column_type)
        seconds?(column) ? Arrow::DataType.timestamp(Arrow::TimeUnit::Millisecond, type.timezone) : type
      end

      private def stored_default(column : ColumnRecord) : String?
        text = column.initial_default
        return text unless text && seconds?(column) && (seconds = text.to_i64?)
        "#{seconds}000"
      end

      private def column_at(column : ColumnRecord, file : DataFileRecord) : ColumnRecord?
        @all_column_versions.find { |v| v.column_id == column.column_id && v.visible_at?(file.begin_snapshot) }
      end

      # Same plan with every column named after its id, which no file column can match.
      private def parquet_plan_by_id : Arrow::Dataset::ParquetScanPlan
        @parquet_plan_by_id ||= begin
          names = @columns.to_h { |c| {c.column_name, "\u0000ducklake-column-#{c.column_id}"} }
          everywhere = @columns.to_h { |c| {c.column_name, !seconds?(c)} }
          tasks = @active_files.map do |file|
            mapping = {} of String => String
            defaults : Hash(String, String?)? = nil
            @columns.each do |c|
              if version = column_at(c, file)
                mapping[names[c.column_name]] = version.column_name
              else
                everywhere[c.column_name] = false
                stored_default(c).try { |value| (defaults ||= {} of String => String?)[names[c.column_name]] = value }
              end
            end
            Arrow::Dataset::ParquetFileTask.new(
              path: file.path,
              size: file.file_size_bytes,
              row_count: file.record_count,
              partition_values: defaults,
              column_mapping: mapping,
              delete_file_paths: delete_paths_for(file),
            )
          end
          fields = @columns.map { |c| Arrow::Field.new(names[c.column_name], stored_type(c), nullable: true) }
          predicates = @predicates.compact_map { |p| rename_predicate(p, names, everywhere) }
          build_parquet_plan(Arrow::Schema.new(fields), tasks, predicates)
        end
      end

      # Predicates only prune, so one on a column some file lacks can be dropped.
      private def rename_predicate(pred : Arrow::Predicate, names : Hash(String, String), everywhere : Hash(String, Bool)) : Arrow::Predicate?
        column = pred.column
        unless column.empty?
          return unless everywhere[column]?
          column = names[column]
        end
        left = pred.left.try { |p| rename_predicate(p, names, everywhere) || return }
        right = pred.right.try { |p| rename_predicate(p, names, everywhere) || return }
        Arrow::Predicate.new(pred.kind, column: column, op: pred.op, value: pred.value, values: pred.values, negated: pred.negated?, left: left, right: right)
      end

      private def build_renamed_column_versions : Hash(Int64, Array(ColumnRecord))?
        return nil if @all_column_versions.empty? || @columns.empty?

        cur_name_by_id = Hash(Int64, String).new(initial_capacity: @columns.size)
        @columns.each { |c| cur_name_by_id[c.column_id] = c.column_name }

        has_renames = @all_column_versions.any? do |cv|
          (cur_name = cur_name_by_id[cv.column_id]?) && cur_name != cv.column_name
        end
        return nil unless has_renames

        vmap = Hash(Int64, Array(ColumnRecord)).new(initial_capacity: @columns.size)
        @all_column_versions.each do |cv|
          next unless cur_name_by_id.has_key?(cv.column_id)
          (vmap[cv.column_id] ||= [] of ColumnRecord) << cv
        end
        vmap
      end
    end

    # Gives batches the table's column names and reports unreadable files as `DuckLakeError`.
    private class ScanStream
      include Arrow::BatchStream

      getter schema : Arrow::Schema
      @rename : Bool

      def initialize(@inner : Arrow::BatchStream, @schema : Arrow::Schema, @pool : Arrow::MemoryPool)
        @rename = @inner.schema != @schema
      end

      def next_batch : Arrow::RecordBatch?
        batch = @inner.next_batch
        return batch if batch.nil? || !@rename
        columns = [] of Arrow::ColumnArray
        selection = batch.selection.try(&.retain)
        begin
          batch.columns.each_with_index { |column, i| columns << SQL::Convert.array(column.retain, @schema[i].data_type, @pool) }
          Arrow::RecordBatch.new(@schema, columns, batch.physical_row_count, selection)
        rescue ex
          columns.each(&.release)
          selection.try(&.release)
          raise ex
        ensure
          batch.release
        end
      rescue ex : ::ObjectStore::NotFoundError | Arrow::Dataset::MissingFileError
        raise NotFoundError.new("DuckLake file is missing: #{ex.message}", cause: ex)
      rescue ex : IO::EOFError | IndexError | OverflowError | ArgumentError
        raise DuckLakeError.new("Invalid DuckLake data file: #{ex.message}", cause: ex)
      rescue ex : ::ObjectStore::Error | IO::Error
        raise StorageError.new("DuckLake cannot read a data file: #{ex.message}", cause: ex)
      end

      def close : Nil
        @inner.close
      end
    end
  end
end
