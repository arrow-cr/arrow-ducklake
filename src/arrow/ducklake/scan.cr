module Arrow
  module DuckLake
    # Backwards-compatible aliases to shared `Arrow::Dataset` Parquet scan runtime primitives.
    alias CachedParquetMeta = Arrow::Dataset::CachedParquetMeta
    alias ParquetMetaCache = Arrow::Dataset::ParquetMetaCache
    alias ScanScratch = Arrow::Dataset::ScanScratch
    alias ParquetScratchPool = Arrow::Dataset::ParquetScratchPool
    alias FastParquetIO = Arrow::Dataset::FastParquetIO
    {% if flag?(:execution_context) %}
      alias ParallelScanContext = Arrow::Dataset::ParallelScanContext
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

      getter store : ::ObjectStore
      getter table_name : String
      getter snapshot_id : Int64
      getter full_schema : Arrow::Schema
      getter schema : Arrow::Schema
      getter active_files : Array(DataFileRecord)
      getter pruned_files : Int32
      getter delete_files : Hash(Int64, Array(DeleteFileRecord))
      getter projection : Array(Int32)?
      getter predicates : Array(Arrow::Predicate)
      getter limit : Int64?

      @columns : Array(ColumnRecord)
      @all_column_versions : Array(ColumnRecord)
      @meta_cache : ParquetMetaCache?
      @metrics : Arrow::Stats::ReadMetrics?
      @bloom_cache : Arrow::Stats::BloomFilterCache?
      @parquet_plan : Arrow::Dataset::ParquetScanPlan? = nil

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

      def file_count : Int32
        @active_files.size
      end

      def open_stream(
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
        parallel : Bool = true,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
      ) : Arrow::BatchStream
        parquet_plan.open_stream(
          pool: pool,
          cancellation: cancellation,
          parallel: parallel,
          metrics: metrics || @metrics,
          bloom_cache: bloom_cache || @bloom_cache,
        )
      end

      def describe(io : IO) : Nil
        parquet_plan.describe(io)
      end

      def describe : String
        parquet_plan.describe
      end

      private def parquet_plan : Arrow::Dataset::ParquetScanPlan
        @parquet_plan ||= Arrow::Dataset::ParquetScanPlan.new(
          store: @store,
          full_schema: @full_schema,
          files: build_parquet_tasks,
          pruned_files: @pruned_files,
          projection: @projection,
          predicates: @predicates,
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

          dels = @delete_files[df.data_file_id]?
          del_paths : Array({String, Int64})? = if dels && !dels.empty?
            dels.map { |d| {d.path, d.file_size_bytes} }
          else
            nil
          end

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
  end
end
