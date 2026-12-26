module Arrow
  module DuckLake
    # Arrow-native handle to a DuckLake table (at the latest snapshot or pinned to a
    # specific historical snapshot for time-travel queries). Implements
    # `Arrow::Dataset::WritableTable` and `Arrow::Dataset::VersionedTable`.
    #
    # ```
    # tbl = catalog.table("analytics", "sales")
    # snap1 = tbl.append([batch], pool: pool)
    # tbl.rename_column("amount", "revenue")
    # batches = tbl.read_batches(columns: ["id", "revenue"], predicates: [Arrow::Predicate.gt("revenue", 100.0)], pool: pool)
    # batches.each(&.release)
    # historical = tbl.at_snapshot(snap1)
    # ```
    class Table
      include Arrow::Dataset::WritableTable
      include Arrow::Dataset::VersionedTable

      # Owning `Catalog` managing metadata and object-store access.
      getter catalog : Catalog
      # Name of the DuckLake schema containing this table.
      getter schema_name : String
      # Logical name of this table.
      getter table_name : String
      # Permanent numeric `TableRecord#table_id`.
      getter table_id : Int64
      # Historical snapshot ID if this handle is pinned for time-travel, or `nil` for live queries.
      getter pinned_snapshot_id : Int64?

      # Creates a `Table` handle bound to `catalog` for `schema_name.table_name`.
      # Typically obtained via `Catalog#table`, `Catalog#table_at_snapshot`, or `Catalog#table_as_of`.
      def initialize(
        @catalog : Catalog,
        @schema_name : String,
        @table_name : String,
        @table_id : Int64,
        @pinned_snapshot_id : Int64? = nil,
      )
      end

      # Returns `#pinned_snapshot_id` when pinned, or the catalog's latest snapshot ID.
      def effective_snapshot_id : Int64
        @pinned_snapshot_id || @catalog.current_snapshot_id
      end

      # Returns the effective snapshot ID (`Arrow::Dataset::VersionedTable#current_snapshot_id`).
      def current_snapshot_id : Int64?
        effective_snapshot_id
      end

      # Returns the active `ColumnRecord`s at `#effective_snapshot_id`, ordered by `column_order`.
      def columns : Array(ColumnRecord)
        @catalog.columns_for_table(@table_id, effective_snapshot_id)
      end

      # Returns the Arrow `Arrow::Schema` of this table at `#effective_snapshot_id`.
      def schema : Arrow::Schema
        Arrow::Schema.new(columns.map(&.to_arrow_field))
      end

      # Returns active `DataFileRecord`s at `#effective_snapshot_id`, ordered by `file_order`.
      def data_files : Array(DataFileRecord)
        @catalog.data_files_for_table(@table_id, effective_snapshot_id)
      end

      # Returns active positional `DeleteFileRecord`s at `#effective_snapshot_id`.
      def delete_files : Array(DeleteFileRecord)
        @catalog.delete_files_for_table(@table_id, effective_snapshot_id)
      end

      # Returns a time-travel `Table` handle pinned to `snapshot_id`
      # (`Arrow::Dataset::VersionedTable#at_snapshot`).
      #
      # ```
      # historical = tbl.at_snapshot(snap1)
      # batches = historical.read_batches(pool: pool)
      # batches.each(&.release)
      # ```
      def at_snapshot(snapshot_id : Int64) : Table
        @catalog.table_at_snapshot(@schema_name, @table_name, snapshot_id)
      end

      # Returns a time-travel `Table` handle pinned to the latest snapshot at or
      # before `timestamp_ms` (`Arrow::Dataset::VersionedTable#as_of`).
      def as_of(timestamp_ms : Int64) : Table
        @catalog.table_as_of(@schema_name, @table_name, timestamp_ms)
      end

      # Returns chronological snapshot descriptors (`Arrow::Dataset::SnapshotInfo`)
      # for snapshots where this table is visible (`Arrow::Dataset::VersionedTable#snapshot_history`).
      def snapshot_history : Array(Arrow::Dataset::SnapshotInfo)
        @catalog.snapshot_history_for_table(@table_id)
      end

      # Reloads the underlying catalog metadata store (`Arrow::Dataset::VersionedTable#refresh`).
      def refresh : self
        @catalog.reload
        self
      end

      # Aggregates table-level row counts, byte sizes, file counts, and column
      # min/max/null bounds across all active data files at the effective snapshot.
      def statistics : TableStatistics
        snap_id = effective_snapshot_id
        files, cols, stats_map = @catalog.snapshot_scan_state(@table_id, snap_id)
        earliest_begin = @catalog.earliest_column_snapshots(@table_id)
        total_rows = files.sum(&.record_count)
        total_bytes = files.sum(&.file_size_bytes)
        col_stats = {} of String => ColumnStatistics
        cols.each do |c|
          nulls : Int64? = 0_i64
          min_v : String? = nil
          max_v : String? = nil
          bounds_unknown = false
          first_begin = earliest_begin[c.column_id]? || c.begin_snapshot
          files.each do |f|
            if st = stats_map[{f.data_file_id, c.column_id}]?
              nulls = nulls.try(&.+(st.null_count))
              if !bounds_unknown
                if (mv = st.min_value) && (xv = st.max_value)
                  min_v = merge_bound(min_v, mv, c.column_type, want_min: true)
                  max_v = merge_bound(max_v, xv, c.column_type, want_min: false)
                elsif st.null_count < f.record_count
                  bounds_unknown = true
                  min_v = nil
                  max_v = nil
                end
              end
            elsif f.record_count > 0
              if first_begin > f.begin_snapshot
                if default = c.initial_default
                  unless bounds_unknown
                    min_v = merge_bound(min_v, default, c.column_type, want_min: true)
                    max_v = merge_bound(max_v, default, c.column_type, want_min: false)
                  end
                else
                  nulls = nulls.try(&.+(f.record_count))
                end
              else
                nulls = nil
                bounds_unknown = true
                min_v = nil
                max_v = nil
              end
            end
          end
          col_stats[c.column_name] = ColumnStatistics.new(
            null_count: nulls,
            min_value: min_v,
            max_value: max_v,
          )
        end
        TableStatistics.new(
          row_count: total_rows,
          total_byte_size: total_bytes,
          file_count: files.size,
          column_statistics: col_stats,
        )
      end

      # Builds a `ScanPlan` applying file-level min/max/null pruning (`FilePruner`),
      # positional (`projection:`) or named (`columns:`) projection, and optional row `limit`.
      #
      # ```
      # plan = tbl.plan_scan(columns: ["id", "amount"], predicates: [Arrow::Predicate.gt("amount", 50.0)], limit: 100_i64)
      # puts "reading #{plan.file_count} files (pruned #{plan.pruned_files})"
      # ```
      def plan_scan(
        projection : Array(Int32)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        limit : Int64? = nil,
        columns : Array(String)? = nil,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
        snapshot_id : Int64? = nil,
      ) : ScanPlan
        if projection && columns
          raise ArgumentError.new("Cannot specify both projection and columns")
        end

        snap_id = snapshot_id || effective_snapshot_id
        has_preds = !predicates.empty?
        pred_col_names = has_preds ? Arrow::Predicate.collect_columns(predicates) : nil
        files, cols, stats_by_file, all_col_versions, dels_by_file = @catalog.snapshot_scan_plan_state(
          @table_id,
          snap_id,
          need_stats: has_preds,
          pred_col_names: pred_col_names,
        )
        full_schema = Arrow::Schema.new(cols.map(&.to_arrow_field))
        resolved_proj = if projection
                          projection
                        elsif col_names = columns
                          col_names.map { |name| full_schema.index_of(name) }
                        else
                          nil
                        end
        norm_preds = has_preds ? Arrow::Predicate.normalize_for_schema(predicates, full_schema) : predicates

        metrics.try(&.record_files_total(files.size))
        kept = if has_preds
                 cols_by_name = Hash(String, ColumnRecord).new(initial_capacity: cols.size)
                 cols.each { |c| cols_by_name[c.column_name] = c }
                 empty_stats = {} of Int64 => FileColumnStats
                 out_kept = Array(DataFileRecord).new(files.size)
                 pruned = 0
                 files.each do |df|
                   file_stats = stats_by_file[df.data_file_id]? || empty_stats
                   if FilePruner.can_prune?(df, cols_by_name, file_stats, norm_preds)
                     pruned += 1
                     next
                   end
                   out_kept << df
                 end
                 metrics.try(&.record_files_pruned(pruned)) if pruned > 0
                 out_kept
               else
                 pruned = 0
                 files
               end

        ScanPlan.new(
          store: @catalog.data_store,
          table_name: "#{@schema_name}.#{@table_name}",
          snapshot_id: snap_id,
          full_schema: full_schema,
          columns: cols,
          all_column_versions: all_col_versions,
          active_files: kept,
          pruned_files: pruned,
          delete_files: dels_by_file,
          projection: resolved_proj,
          predicates: norm_preds,
          limit: limit,
          meta_cache: @catalog.parquet_meta_cache,
          metrics: metrics,
          bloom_cache: bloom_cache,
        )
      end

      # Alias for `#plan_scan`.
      def scan_plan(
        projection : Array(Int32)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        limit : Int64? = nil,
        columns : Array(String)? = nil,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
        snapshot_id : Int64? = nil,
      ) : ScanPlan
        plan_scan(
          projection: projection,
          predicates: predicates,
          limit: limit,
          columns: columns,
          metrics: metrics,
          bloom_cache: bloom_cache,
          snapshot_id: snapshot_id,
        )
      end

      # Plans and immediately opens an `Arrow::BatchStream` over this table.
      def scan(
        projection : Array(Int32)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        limit : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
        parallel : Bool = true,
        columns : Array(String)? = nil,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
        snapshot_id : Int64? = nil,
      ) : Arrow::BatchStream
        plan_scan(
          projection: projection,
          predicates: predicates,
          limit: limit,
          columns: columns,
          metrics: metrics,
          bloom_cache: bloom_cache,
          snapshot_id: snapshot_id,
        ).open_stream(
          pool: pool,
          cancellation: cancellation,
          parallel: parallel,
          metrics: metrics,
          bloom_cache: bloom_cache,
        )
      end

      # Alias for `#scan`.
      def open_stream(
        projection : Array(Int32)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        limit : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
        parallel : Bool = true,
        columns : Array(String)? = nil,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
        snapshot_id : Int64? = nil,
      ) : Arrow::BatchStream
        scan(
          projection: projection,
          predicates: predicates,
          limit: limit,
          pool: pool,
          cancellation: cancellation,
          parallel: parallel,
          columns: columns,
          metrics: metrics,
          bloom_cache: bloom_cache,
          snapshot_id: snapshot_id,
        )
      end

      # Scans this table and materializes all matching `Arrow::RecordBatch`es.
      # Caller owns and must call `#release` on each returned batch.
      #
      # ```
      # batches = tbl.read_batches(columns: ["id"], predicates: [Arrow::Predicate.eq("id", 42_i64)], pool: pool)
      # batches.each(&.release)
      # ```
      def read_batches(
        projection : Array(Int32)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        limit : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
        parallel : Bool = true,
        columns : Array(String)? = nil,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
        snapshot_id : Int64? = nil,
      ) : Array(Arrow::RecordBatch)
        scan(
          projection: projection,
          predicates: predicates,
          limit: limit,
          pool: pool,
          cancellation: cancellation,
          parallel: parallel,
          columns: columns,
          metrics: metrics,
          bloom_cache: bloom_cache,
          snapshot_id: snapshot_id,
        ).collect_batches
      end

      # Appends `batches` to this table and returns the committed snapshot ID (`Int64`).
      # Conforms to `Arrow::Dataset::WritableTable#append`.
      #
      # ```
      # snap_id = tbl.append([batch], pool: pool)
      # ```
      def append(
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : Int64
        append_batches(batches, pool: pool, options: options)
      end

      # Streams batches from `stream` into this table and returns the committed snapshot ID (`Int64`).
      # Closes `stream` if this handle is pinned to a historical snapshot and cannot be mutated.
      def append_stream(
        stream : Arrow::BatchStream,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Int64
        begin
          ensure_writable!
        rescue ex
          stream.close
          raise ex
        end
        super
      end

      # Writes `batches` to a new Parquet data file and atomically commits a new snapshot.
      # Raises `DuckLakeError` if called on a time-travel pinned table handle.
      def append_batches(
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : Int64
        ensure_writable!
        @catalog.append_batches(@schema_name, @table_name, batches, pool, options)
      end

      # Atomically replaces all active data and delete files of this table with
      # `batches` and returns the committed snapshot ID (`Int64`).
      #
      # ```
      # snap_id = tbl.overwrite([replacement_batch], pool: pool)
      # ```
      def overwrite(
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : Int64
        overwrite_batches(batches, pool: pool, options: options)
      end

      # Atomically replaces all active data and delete files of this table with
      # `batches` in a single new snapshot while keeping prior snapshots readable.
      # Raises `DuckLakeError` if called on a time-travel pinned table handle.
      def overwrite_batches(
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : Int64
        ensure_writable!
        @catalog.overwrite_batches(@schema_name, @table_name, batches, pool, options)
      end

      # Adds a new column to this table at a new snapshot and returns the snapshot ID.
      def add_column(
        name : String,
        data_type : Arrow::DataType,
        nullable : Bool = true,
        initial_default : String? = nil,
      ) : Int64
        ensure_writable!
        @catalog.add_column(@schema_name, @table_name, name, data_type, nullable: nullable, initial_default: initial_default)
      end

      # Adds a new column from an `Arrow::Field` and returns the new snapshot ID.
      def add_column(field : Arrow::Field, initial_default : String? = nil) : Int64
        ensure_writable!
        @catalog.add_column(@schema_name, @table_name, field, initial_default: initial_default)
      end

      # Renames `old_name` to `new_name` while preserving its permanent `column_id`.
      def rename_column(old_name : String, new_name : String) : Int64
        ensure_writable!
        @catalog.rename_column(@schema_name, @table_name, old_name, new_name)
      end

      # Drops `column_name` at a new snapshot while keeping historical snapshots readable.
      def drop_column(column_name : String) : Int64
        ensure_writable!
        @catalog.drop_column(@schema_name, @table_name, column_name)
      end

      private def ensure_writable! : Nil
        if sid = @pinned_snapshot_id
          raise DuckLakeError.new("Cannot mutate time-travel pinned DuckLake table at snapshot #{sid}")
        end
      end

      private def merge_bound(current : String?, candidate : String, column_type : String, want_min : Bool) : String
        return candidate if current.nil?
        dt = Types.to_arrow_type(column_type)
        a = Arrow::Predicate.parse_partition_value(current, dt)
        b = Arrow::Predicate.parse_partition_value(candidate, dt)
        cmp = Arrow::Predicate.compare_values(b, a) || (candidate <=> current)
        if want_min
          cmp < 0 ? candidate : current
        else
          cmp > 0 ? candidate : current
        end
      end
    end

    # **DuckLake Catalog** implementing the open DuckLake relational lakehouse
    # metadata architecture and `Arrow::Dataset::Catalog`, with pluggable
    # transactional `MetadataStore`, Parquet data and positional delete storage
    # on any `::ObjectStore`, full ACID snapshot time-travel, column-ID-preserving
    # schema evolution (`add_column`, `rename_column`, `drop_column`), file-level
    # min/max statistics pruning, snapshot expiration, and Arrow metadata table readers.
    #
    # ```
    # catalog = Arrow::DuckLake::Catalog.open(store, "warehouse")
    # catalog.create_schema("analytics")
    # catalog.create_table("analytics", "sales", schema)
    # tbl = catalog.open_table(["analytics"], "sales")
    # snap_id = tbl.append([batch], pool: pool)
    # ```
    class Catalog
      include Arrow::Dataset::Catalog

      # Backing `ObjectStore` used to store Parquet data and positional delete files.
      getter data_store : ::ObjectStore
      # Normalized root prefix under `#data_store` for table data and delete files.
      getter data_prefix : String
      # Transactional `MetadataStore` backing all 7 DuckLake metadata tables.
      getter metadata_store : MetadataStore
      # Shared `ParquetMetaCache` reused across scans issued from this catalog.
      getter parquet_meta_cache : ParquetMetaCache

      # Creates a `Catalog` storing Parquet files under `data_prefix` in `data_store`
      # and managing metadata via `metadata_store` (defaults to `MemoryMetadataStore`).
      #
      # ```
      # store = ObjectStore::MemoryObjectStore.new
      # catalog = Arrow::DuckLake::Catalog.new(store, "warehouse")
      # ```
      def initialize(
        @data_store : ::ObjectStore,
        data_prefix : String = "ducklake",
        @metadata_store : MetadataStore = MemoryMetadataStore.new,
      )
        @data_prefix = Arrow::Dataset::StorePaths.join(data_prefix)
        @parquet_meta_cache = ParquetMetaCache.new
      end

      # Convenience constructor backed by JSON-checkpointed `ObjectStoreMetadataStore`.
      #
      # ```
      # store = ObjectStore::MemoryObjectStore.new
      # catalog = Arrow::DuckLake::Catalog.open(store, "warehouse")
      # ```
      def self.open(
        store : ::ObjectStore,
        data_prefix : String = "ducklake",
        metadata_path : String? = nil,
      ) : Catalog
        clean = Arrow::Dataset::StorePaths.join(data_prefix)
        mpath = metadata_path || Arrow::Dataset::StorePaths.join(clean, "ducklake_metadata.json")
        meta_store = ObjectStoreMetadataStore.new(store, mpath)
        new(store, clean, meta_store)
      end

      # Returns the latest committed snapshot ID in this catalog.
      def current_snapshot_id : Int64
        @metadata_store.read_state(&.current_snapshot.snapshot_id)
      end

      # Returns a copy of all committed `Snapshot` records in chronological order.
      def snapshots : Array(Snapshot)
        @metadata_store.read_state(&.snapshots.dup)
      end

      # Reloads metadata from the underlying `#metadata_store`.
      def reload : Nil
        @metadata_store.reload
      end

      # --- Schema CRUD ---

      # Creates a new DuckLake schema in a new snapshot, raising `AlreadyExistsError`
      # if a visible schema with `name` already exists.
      def create_schema(name : String) : SchemaRecord
        @metadata_store.transact do |state|
          cur = state.current_snapshot
          if state.schemas.any? { |s| s.visible_at?(cur.snapshot_id) && s.schema_name == name }
            raise AlreadyExistsError.new("DuckLake schema #{name.inspect} already exists")
          end

          new_snap_id = cur.snapshot_id + 1_i64
          schema_id = cur.next_catalog_id
          rec = SchemaRecord.new(
            schema_id: schema_id,
            schema_uuid: UUID.random.to_s,
            begin_snapshot: new_snap_id,
            schema_name: name,
            path: "#{name}/",
          )
          state.schemas << rec
          state.snapshots << Snapshot.new(
            snapshot_id: new_snap_id,
            snapshot_time: Time.utc.to_unix_ms,
            schema_version: cur.schema_version + 1_i64,
            next_catalog_id: schema_id + 1_i64,
            next_file_id: cur.next_file_id,
          )
          rec
        end
      end

      # Drops `name` at a new snapshot. Raises `ConflictError` if the schema contains
      # active tables unless `cascade: true` is passed.
      def drop_schema(name : String, cascade : Bool = false) : Int64
        @metadata_store.transact do |state|
          cur = state.current_snapshot
          sch_idx = state.schemas.index { |s| s.visible_at?(cur.snapshot_id) && s.schema_name == name }
          raise NotFoundError.new("DuckLake schema #{name.inspect} not found at snapshot #{cur.snapshot_id}") unless sch_idx
          sch = state.schemas[sch_idx]

          active_tables = state.tables.select { |t| t.schema_id == sch.schema_id && t.visible_at?(cur.snapshot_id) }
          if !active_tables.empty? && !cascade
            raise ConflictError.new("Cannot drop non-empty DuckLake schema #{name.inspect} without cascade: true")
          end

          new_snap_id = cur.snapshot_id + 1_i64
          sch.end_snapshot = new_snap_id
          state.schemas[sch_idx] = sch

          if !active_tables.empty?
            table_ids = active_tables.map(&.table_id).to_set
            end_tables_unlocked(state, table_ids, cur.snapshot_id, new_snap_id)
          end

          state.snapshots << Snapshot.new(
            snapshot_id: new_snap_id,
            snapshot_time: Time.utc.to_unix_ms,
            schema_version: cur.schema_version + 1_i64,
            next_catalog_id: cur.next_catalog_id,
            next_file_id: cur.next_file_id,
          )
          new_snap_id
        end
      end

      # Lists all visible `SchemaRecord`s at `snapshot_id` (default: latest snapshot).
      def list_schemas(snapshot_id : Int64? = nil) : Array(SchemaRecord)
        @metadata_store.read_state do |state|
          sid = snapshot_id || state.current_snapshot.snapshot_id
          state.schemas.select(&.visible_at?(sid))
        end
      end

      # Lists the names of all visible schemas at `snapshot_id` (default: latest snapshot).
      def schema_names(snapshot_id : Int64? = nil) : Array(String)
        list_schemas(snapshot_id).map(&.schema_name)
      end

      # Returns the visible `SchemaRecord` named `name` at `snapshot_id`, or `nil` if absent.
      def schema?(name : String, snapshot_id : Int64? = nil) : SchemaRecord?
        @metadata_store.read_state do |state|
          sid = snapshot_id || state.current_snapshot.snapshot_id
          state.schemas.find { |s| s.visible_at?(sid) && s.schema_name == name }
        end
      end

      # --- Table CRUD ---

      # Creates a new DuckLake table with `schema` under `schema_name` in a new
      # snapshot, assigning permanent `column_id`s to each column.
      def create_table(
        schema_name : String,
        table_name : String,
        schema : Arrow::Schema,
      ) : TableRecord
        @metadata_store.transact do |state|
          cur = state.current_snapshot
          sch = find_schema!(state, schema_name, cur.snapshot_id)
          if state.tables.any? { |t| t.schema_id == sch.schema_id && t.visible_at?(cur.snapshot_id) && t.table_name == table_name }
            raise AlreadyExistsError.new("DuckLake table #{schema_name}.#{table_name} already exists")
          end

          new_snap_id = cur.snapshot_id + 1_i64
          next_cat_id = cur.next_catalog_id
          table_id = next_cat_id
          next_cat_id += 1_i64

          tbl = TableRecord.new(
            table_id: table_id,
            table_uuid: UUID.random.to_s,
            begin_snapshot: new_snap_id,
            schema_id: sch.schema_id,
            table_name: table_name,
            path: "#{table_name}/",
          )
          state.tables << tbl

          schema.fields.each_with_index do |field, idx|
            col_id = next_cat_id
            next_cat_id += 1_i64
            state.columns << ColumnRecord.new(
              column_id: col_id,
              begin_snapshot: new_snap_id,
              table_id: table_id,
              column_order: idx,
              column_name: field.name,
              column_type: Types.from_arrow_type(field.data_type),
              nullable: field.nullable?,
            )
          end

          state.snapshots << Snapshot.new(
            snapshot_id: new_snap_id,
            snapshot_time: Time.utc.to_unix_ms,
            schema_version: cur.schema_version + 1_i64,
            next_catalog_id: next_cat_id,
            next_file_id: cur.next_file_id,
          )
          tbl
        end
      end

      # Drops `schema_name.table_name` at a new snapshot while keeping historical
      # snapshots readable for time-travel queries.
      def drop_table(schema_name : String, table_name : String) : Int64
        @metadata_store.transact do |state|
          cur = state.current_snapshot
          sch = find_schema!(state, schema_name, cur.snapshot_id)
          tbl = find_table!(state, sch.schema_id, table_name, cur.snapshot_id)
          new_snap_id = cur.snapshot_id + 1_i64

          end_tables_unlocked(state, Set{tbl.table_id}, cur.snapshot_id, new_snap_id)

          state.snapshots << Snapshot.new(
            snapshot_id: new_snap_id,
            snapshot_time: Time.utc.to_unix_ms,
            schema_version: cur.schema_version + 1_i64,
            next_catalog_id: cur.next_catalog_id,
            next_file_id: cur.next_file_id,
          )
          new_snap_id
        end
      end

      # Lists all visible `TableRecord`s in `schema_name` at `snapshot_id` (default: latest).
      def list_tables(schema_name : String, snapshot_id : Int64? = nil) : Array(TableRecord)
        @metadata_store.read_state do |state|
          sid = snapshot_id || state.current_snapshot.snapshot_id
          sch = state.schemas.find { |s| s.visible_at?(sid) && s.schema_name == schema_name }
          return [] of TableRecord unless sch
          state.tables.select { |t| t.schema_id == sch.schema_id && t.visible_at?(sid) }
        end
      end

      # Lists the names of all visible tables in `schema_name` at `snapshot_id` (default: latest).
      def table_names(schema_name : String, snapshot_id : Int64? = nil) : Array(String)
        list_tables(schema_name, snapshot_id).map(&.table_name)
      end

      # Returns a live `Table` handle for `schema_name.table_name`, or `nil` if not found.
      def table?(schema_name : String, table_name : String) : Table?
        @metadata_store.read_state do |state|
          sid = state.current_snapshot.snapshot_id
          sch = state.schemas.find { |s| s.visible_at?(sid) && s.schema_name == schema_name }
          return nil unless sch
          tbl = state.tables.find { |t| t.schema_id == sch.schema_id && t.visible_at?(sid) && t.table_name == table_name }
          return nil unless tbl
          Table.new(self, schema_name, table_name, tbl.table_id)
        end
      end

      # Returns a live `Table` handle for `schema_name.table_name`, raising
      # `NotFoundError` if the schema or table does not exist.
      def table(schema_name : String, table_name : String) : Table
        table?(schema_name, table_name) ||
          raise NotFoundError.new("DuckLake table #{schema_name}.#{table_name} not found")
      end

      # Returns a time-travel `Table` handle pinned to `snapshot_id`.
      def table_at_snapshot(
        schema_name : String,
        table_name : String,
        snapshot_id : Int64,
      ) : Table
        @metadata_store.read_state do |state|
          unless state.snapshots.any? { |s| s.snapshot_id == snapshot_id }
            raise NotFoundError.new("DuckLake snapshot #{snapshot_id} does not exist")
          end
          sch = find_schema!(state, schema_name, snapshot_id)
          tbl = find_table!(state, sch.schema_id, table_name, snapshot_id)
          Table.new(self, schema_name, table_name, tbl.table_id, pinned_snapshot_id: snapshot_id)
        end
      end

      # Returns a time-travel `Table` handle pinned to the latest snapshot whose
      # `snapshot_time` is `<= timestamp_ms` (Unix epoch milliseconds).
      def table_as_of(
        schema_name : String,
        table_name : String,
        timestamp_ms : Int64,
      ) : Table
        @metadata_store.read_state do |state|
          snap = state.snapshots.reverse_each.find { |s| s.snapshot_time <= timestamp_ms } ||
                 raise NotFoundError.new("No DuckLake snapshot found at or before timestamp #{timestamp_ms}")
          sch = find_schema!(state, schema_name, snap.snapshot_id)
          tbl = find_table!(state, sch.schema_id, table_name, snap.snapshot_id)
          Table.new(self, schema_name, table_name, tbl.table_id, pinned_snapshot_id: snap.snapshot_id)
        end
      end

      # --- Arrow::Dataset::Catalog conformance ---

      # Lists all visible schemas as single-element namespace arrays (`Arrow::Dataset::Catalog#list_namespaces`).
      def list_namespaces : Array(Array(String))
        schema_names.map { |name| [name] }
      end

      # Lists table names in `namespace` (`Arrow::Dataset::Catalog#list_tables`).
      def list_tables(namespace : Array(String)) : Array(String)
        return [] of String if namespace.empty?
        table_names(namespace_to_schema(namespace))
      end

      # Returns `true` if `name` exists in `namespace` (`Arrow::Dataset::Catalog#table_exists?`).
      def table_exists?(namespace : Array(String), name : String) : Bool
        return false if namespace.empty?
        !table?(namespace_to_schema(namespace), name).nil?
      end

      # Opens `name` in `namespace` as a live `Table` (`Arrow::Dataset::Catalog#open_table`).
      def open_table(namespace : Array(String), name : String) : Table
        raise NotFoundError.new("DuckLake namespace cannot be empty") if namespace.empty?
        table(namespace_to_schema(namespace), name)
      end

      # Drops `name` from `namespace` (`Arrow::Dataset::Catalog#drop_table`).
      def drop_table(namespace : Array(String), name : String) : Int64
        raise NotFoundError.new("DuckLake namespace cannot be empty") if namespace.empty?
        drop_table(namespace_to_schema(namespace), name)
      end

      # --- Data & Delete File Operations ---

      # Writes `batches` to a new Parquet data file in `@data_store`, computes
      # per-column min/max/null_count stats, and atomically commits a new snapshot.
      def append_batches(
        schema_name : String,
        table_name : String,
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : Int64
        sch_rec, tbl_rec, cols, pre_file_id = @metadata_store.read_state do |state|
          cur = state.current_snapshot
          sch = find_schema!(state, schema_name, cur.snapshot_id)
          tbl = find_table!(state, sch.schema_id, table_name, cur.snapshot_id)
          c = active_columns_for(state, tbl.table_id, cur.snapshot_id)
          {sch, tbl, c, cur.next_file_id}
        end

        validate_batches!(cols, batches)
        rel_path : String? = nil
        file_size_bytes = 0_i64
        if batches.any? { |b| b.row_count > 0 }
          path = build_data_file_path(sch_rec.path, tbl_rec.path, pre_file_id)
          file_size_bytes = DuckLake.storing("write file #{path.inspect}") do
            Arrow::Dataset::ParquetIO.write_batches(@data_store, path, batches.first.schema, batches, pool: pool, options: options)
          end
          rel_path = path
        end

        @metadata_store.transact do |state|
          cur = state.current_snapshot
          sch = find_schema!(state, schema_name, cur.snapshot_id)
          tbl = find_table!(state, sch.schema_id, table_name, cur.snapshot_id)
          cur_cols = active_columns_for(state, tbl.table_id, cur.snapshot_id)
          ensure_columns_unchanged!(schema_name, table_name, cols, cur_cols)
          new_snap_id = cur.snapshot_id + 1_i64
          next_fid = cur.next_file_id
          if path = rel_path
            file_id = next_fid
            next_fid += 1_i64
            row_count, col_stats = StatsCollector.collect(file_id, tbl.table_id, cur_cols, batches)
            file_order = 0_i64
            row_id_start = 0_i64
            state.data_files.each do |f|
              next unless f.table_id == tbl.table_id
              file_order = Math.max(file_order, f.file_order + 1)
              row_id_start = Math.max(row_id_start, f.row_id_start + f.record_count)
            end

            state.data_files << DataFileRecord.new(
              data_file_id: file_id,
              table_id: tbl.table_id,
              begin_snapshot: new_snap_id,
              file_order: file_order,
              path: path,
              record_count: row_count,
              file_size_bytes: file_size_bytes,
              row_id_start: row_id_start,
            )
            col_stats.each { |st| state.file_column_stats << st }
          end

          state.snapshots << Snapshot.new(
            snapshot_id: new_snap_id,
            snapshot_time: Time.utc.to_unix_ms,
            schema_version: cur.schema_version,
            next_catalog_id: cur.next_catalog_id,
            next_file_id: next_fid,
          )
          new_snap_id
        end
      end

      # Atomically replaces all active data and delete files of `table_name` with
      # `batches` in a single new snapshot, preserving prior snapshots for time-travel.
      def overwrite_batches(
        schema_name : String,
        table_name : String,
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : Int64
        sch_rec, tbl_rec, cols, pre_file_id = @metadata_store.read_state do |state|
          cur = state.current_snapshot
          sch = find_schema!(state, schema_name, cur.snapshot_id)
          tbl = find_table!(state, sch.schema_id, table_name, cur.snapshot_id)
          c = active_columns_for(state, tbl.table_id, cur.snapshot_id)
          {sch, tbl, c, cur.next_file_id}
        end

        validate_batches!(cols, batches)
        has_rows = batches.any? { |b| b.row_count > 0 }
        rel_path : String? = nil
        file_size_bytes = 0_i64

        if has_rows
          write_schema = batches.first.schema
          path = build_data_file_path(sch_rec.path, tbl_rec.path, pre_file_id)
          file_size_bytes = DuckLake.storing("write file #{path.inspect}") do
            Arrow::Dataset::ParquetIO.write_batches(@data_store, path, write_schema, batches, pool: pool, options: options)
          end
          rel_path = path
        end

        @metadata_store.transact do |state|
          cur = state.current_snapshot
          sch = find_schema!(state, schema_name, cur.snapshot_id)
          tbl = find_table!(state, sch.schema_id, table_name, cur.snapshot_id)
          cur_cols = active_columns_for(state, tbl.table_id, cur.snapshot_id)
          ensure_columns_unchanged!(schema_name, table_name, cols, cur_cols)
          new_snap_id = cur.snapshot_id + 1_i64

          state.data_files.each_with_index do |df, i|
            if df.table_id == tbl.table_id && df.visible_at?(cur.snapshot_id)
              df.end_snapshot = new_snap_id
              state.data_files[i] = df
            end
          end

          state.delete_files.each_with_index do |df, i|
            if df.table_id == tbl.table_id && df.visible_at?(cur.snapshot_id)
              df.end_snapshot = new_snap_id
              state.delete_files[i] = df
            end
          end

          next_fid = cur.next_file_id
          if path = rel_path
            file_id = next_fid
            next_fid += 1_i64
            row_count, col_stats = StatsCollector.collect(file_id, tbl.table_id, cur_cols, batches)
            state.data_files << DataFileRecord.new(
              data_file_id: file_id,
              table_id: tbl.table_id,
              begin_snapshot: new_snap_id,
              file_order: 0_i64,
              path: path,
              record_count: row_count,
              file_size_bytes: file_size_bytes,
              row_id_start: 0_i64,
            )
            col_stats.each { |st| state.file_column_stats << st }
          end

          state.snapshots << Snapshot.new(
            snapshot_id: new_snap_id,
            snapshot_time: Time.utc.to_unix_ms,
            schema_version: cur.schema_version,
            next_catalog_id: cur.next_catalog_id,
            next_file_id: next_fid,
          )
          new_snap_id
        end
      end

      # Marks active data files whose `data_file_id` is in `file_ids` as deleted
      # (`end_snapshot = new_snap_id`) while preserving historical snapshots intact
      # for time-travel queries.
      def delete_files(
        schema_name : String,
        table_name : String,
        file_ids : Array(Int64),
      ) : Int64
        targets = file_ids.to_set
        delete_files_where(schema_name, table_name) { |df| targets.includes?(df.data_file_id) }
      end

      # Marks active data files whose full path or basename matches an entry in
      # `file_paths` as deleted (`end_snapshot = new_snap_id`) in a new snapshot.
      def delete_files(
        schema_name : String,
        table_name : String,
        file_paths : Array(String),
      ) : Int64
        targets = file_paths.to_set
        delete_files_where(schema_name, table_name) do |df|
          targets.includes?(df.path) || targets.includes?(::File.basename(df.path))
        end
      end

      # Registers a `DeleteFileRecord` (positional/row-level delete file metadata) in a new snapshot.
      def add_delete_file(
        schema_name : String,
        table_name : String,
        data_file_id : Int64,
        path : String,
        delete_count : Int64,
        file_size_bytes : Int64,
      ) : Int64
        @metadata_store.transact do |state|
          cur = state.current_snapshot
          sch = find_schema!(state, schema_name, cur.snapshot_id)
          tbl = find_table!(state, sch.schema_id, table_name, cur.snapshot_id)
          target = state.data_files.find { |f| f.table_id == tbl.table_id && f.data_file_id == data_file_id } ||
                   raise NotFoundError.new("DuckLake data file #{data_file_id} not found in #{schema_name}.#{table_name}")
          unless target.visible_at?(cur.snapshot_id)
            raise ConflictError.new("DuckLake data file #{data_file_id} was removed from #{schema_name}.#{table_name} concurrently")
          end
          new_snap_id = cur.snapshot_id + 1_i64
          del_id = cur.next_file_id

          state.delete_files << DeleteFileRecord.new(
            delete_file_id: del_id,
            table_id: tbl.table_id,
            begin_snapshot: new_snap_id,
            data_file_id: data_file_id,
            path: path,
            delete_count: delete_count,
            file_size_bytes: file_size_bytes,
          )
          state.snapshots << Snapshot.new(
            snapshot_id: new_snap_id,
            snapshot_time: Time.utc.to_unix_ms,
            schema_version: cur.schema_version,
            next_catalog_id: cur.next_catalog_id,
            next_file_id: del_id + 1_i64,
          )
          new_snap_id
        end
      end

      # Writes a Parquet positional delete file (`file_path : VARCHAR`, `pos : BIGINT`)
      # for `data_file_id` into `@data_store` and atomically commits its `DeleteFileRecord`.
      #
      # ```
      # file_id = tbl.data_files.first.data_file_id
      # snap_id = catalog.write_delete_file("analytics", "sales", file_id, [0_i64, 2_i64], pool: pool)
      # ```
      def write_delete_file(
        schema_name : String,
        table_name : String,
        data_file_id : Int64,
        positions : Array(Int64),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : Int64
        sch_rec, tbl_rec, data_file, pre_file_id = @metadata_store.read_state do |state|
          cur = state.current_snapshot
          sch = find_schema!(state, schema_name, cur.snapshot_id)
          tbl = find_table!(state, sch.schema_id, table_name, cur.snapshot_id)
          df = state.data_files.find { |f| f.table_id == tbl.table_id && f.data_file_id == data_file_id && f.visible_at?(cur.snapshot_id) } ||
               raise NotFoundError.new("Active DuckLake data file #{data_file_id} not found in #{schema_name}.#{table_name}")
          {sch, tbl, df, cur.next_file_id}
        end

        rel_path = build_delete_file_path(sch_rec.path, tbl_rec.path, pre_file_id)
        written_bytes, deleted_count = DuckLake.storing("write file #{rel_path.inspect}") do
          Arrow::Dataset::PositionalDeletes.write_single_file_deletes(@data_store, rel_path, data_file.path, positions, pool: pool, options: options)
        end

        add_delete_file(
          schema_name,
          table_name,
          data_file_id,
          rel_path,
          deleted_count,
          written_bytes,
        )
      end

      # Expires snapshots strictly older than `older_than_snapshot_id` (always retaining
      # the latest snapshot), compacting superseded metadata rows and optionally deleting
      # orphaned data/delete files from `@data_store`. Returns count of expired snapshots.
      #
      # ```
      # expired = catalog.expire_snapshots(catalog.current_snapshot_id, delete_orphan_files: true)
      # ```
      def expire_snapshots(
        older_than_snapshot_id : Int64,
        delete_orphan_files : Bool = false,
      ) : Int32
        orphan_paths = [] of String
        expired_count = @metadata_store.transact do |state|
          orphan_paths.clear
          latest_id = state.current_snapshot.snapshot_id
          cutoff = Math.min(older_than_snapshot_id, latest_id)

          before = state.snapshots.size
          state.snapshots.reject! { |s| s.snapshot_id < cutoff && s.snapshot_id < latest_id }
          removed = before - state.snapshots.size

          expired_file_ids = Set(Int64).new
          state.data_files.reject! do |df|
            if (es = df.end_snapshot) && es <= cutoff
              expired_file_ids << df.data_file_id
              orphan_paths << df.path
              true
            else
              false
            end
          end

          state.delete_files.reject! do |df|
            if (es = df.end_snapshot) && es <= cutoff
              orphan_paths << df.path
              true
            else
              false
            end
          end

          unless expired_file_ids.empty?
            state.file_column_stats.reject! { |st| expired_file_ids.includes?(st.data_file_id) }
          end

          expired_table_ids = Set(Int64).new
          state.tables.reject! do |t|
            if (es = t.end_snapshot) && es <= cutoff
              expired_table_ids << t.table_id
              true
            else
              false
            end
          end

          unless expired_table_ids.empty?
            state.columns.reject! { |c| expired_table_ids.includes?(c.table_id) }
          end

          state.schemas.reject! { |s| (es = s.end_snapshot) && es <= cutoff }
          # Another entry can have the same file.
          orphan_paths -= state.data_files.map(&.path)
          orphan_paths -= state.delete_files.map(&.path)
          removed
        end

        if delete_orphan_files && !orphan_paths.empty?
          DuckLake.storing("delete old files") do
            existing = orphan_paths.select { |p| @data_store.exists?(p) }
            @data_store.delete_many(existing) unless existing.empty?
          end
        end
        expired_count
      end

      # Names of the files that this class writes. SQL catalogs, which can share the directories
      # after a migration, use others.
      private OWN_FILE = /\Aducklake-(delete-)?\d+-[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}\.parquet\z/

      # Deletes the data and delete files below `#data_prefix` that the catalog does not know,
      # and partly written files. Writers leave them behind when they are killed, or when their
      # commit fails. Returns their paths; with `dry_run` nothing is deleted.
      #
      # Files that changed after `older_than` are kept, since a running writer can be about to commit
      # them. By default that is two days ago.
      #
      # ```
      # catalog.delete_orphaned_files(older_than: Time.utc - 1.hour)
      # ```
      def delete_orphaned_files(older_than : Time? = nil, dry_run : Bool = false) : Array(String)
        started = Time.utc
        limit = older_than || started - Leftovers::DEFAULT_AGE
        # List first, so that files committed in between are known.
        prefix = @data_prefix.empty? || @data_prefix.ends_with?('/') ? @data_prefix : "#{@data_prefix}/"
        files = DuckLake.storing("list #{prefix.inspect}") { @data_store.list(prefix) }.select { |path| ::File.basename(path).matches?(OWN_FILE) }
        files.concat(Leftovers.temporary_files(@data_store, prefix, OWN_FILE))
        # Tables are two levels down. What is deeper belongs to a lake inside of this one.
        # A path that does not begin with the prefix is one that the store names in another way than the catalog.
        stores = files.select { |path| path.starts_with?(prefix) && path.lchop(prefix).count('/') == 2 }.to_h { |path| {path, @data_store} }
        if (metadata = @metadata_store).is_a?(ObjectStoreMetadataStore)
          metadata.temporary_files.each { |path| stores[path] = metadata.store }
        end
        return [] of String if stores.empty?
        reload
        known = @metadata_store.read_state do |state|
          state.data_files.map(&.path).to_set.concat(state.delete_files.map(&.path))
        end
        orphans = stores.keys.select { |path| !known.includes?(path) && Leftovers.old?(stores[path], path, limit, started) }
        orphans.each { |path| DuckLake.storing("delete file #{path.inspect}") { stores[path].delete(path) } } unless dry_run
        orphans
      end

      # --- Schema Evolution (by permanent `column_id`) ---

      # Appends a new column to `schema_name.table_name` at a new snapshot with a
      # freshly assigned permanent `column_id`.
      def add_column(
        schema_name : String,
        table_name : String,
        name : String,
        data_type : Arrow::DataType,
        nullable : Bool = true,
        initial_default : String? = nil,
      ) : Int64
        add_column(schema_name, table_name, Arrow::Field.new(name, data_type, nullable: nullable), initial_default: initial_default)
      end

      # Appends a new column from an `Arrow::Field` to `schema_name.table_name` at a new snapshot.
      def add_column(
        schema_name : String,
        table_name : String,
        field : Arrow::Field,
        initial_default : String? = nil,
      ) : Int64
        if default = initial_default
          parsed = Arrow::Predicate.parse_partition_value(default, field.data_type)
          raise Arrow::SchemaError.new("Invalid default #{default.inspect} for column #{field.name.inspect} of type #{field.data_type}") if parsed.nil?
        end
        @metadata_store.transact do |state|
          cur = state.current_snapshot
          sch = find_schema!(state, schema_name, cur.snapshot_id)
          tbl = find_table!(state, sch.schema_id, table_name, cur.snapshot_id)
          active_cols = active_columns_for(state, tbl.table_id, cur.snapshot_id)

          if active_cols.any? { |c| c.column_name == field.name }
            raise Arrow::SchemaError.new("Column #{field.name.inspect} already exists in DuckLake table #{schema_name}.#{table_name}")
          end

          new_snap_id = cur.snapshot_id + 1_i64
          col_id = cur.next_catalog_id
          next_order = (active_cols.max_of?(&.column_order) || -1) + 1

          state.columns << ColumnRecord.new(
            column_id: col_id,
            begin_snapshot: new_snap_id,
            table_id: tbl.table_id,
            column_order: next_order,
            column_name: field.name,
            column_type: Types.from_arrow_type(field.data_type),
            nullable: field.nullable?,
            initial_default: initial_default,
          )
          state.snapshots << Snapshot.new(
            snapshot_id: new_snap_id,
            snapshot_time: Time.utc.to_unix_ms,
            schema_version: cur.schema_version + 1_i64,
            next_catalog_id: col_id + 1_i64,
            next_file_id: cur.next_file_id,
          )
          new_snap_id
        end
      end

      # Renames a column while preserving its permanent `column_id` so historical
      # Parquet files and `FileColumnStats` remain valid.
      #
      # ```
      # snap_id = catalog.rename_column("analytics", "sales", "amount", "revenue")
      # ```
      def rename_column(
        schema_name : String,
        table_name : String,
        old_name : String,
        new_name : String,
      ) : Int64
        @metadata_store.transact do |state|
          cur = state.current_snapshot
          sch = find_schema!(state, schema_name, cur.snapshot_id)
          tbl = find_table!(state, sch.schema_id, table_name, cur.snapshot_id)

          target_idx : Int32? = nil
          state.columns.each_with_index do |c, i|
            next unless c.table_id == tbl.table_id && c.visible_at?(cur.snapshot_id)
            if c.column_name == new_name
              raise Arrow::SchemaError.new("Column #{new_name.inspect} already exists in DuckLake table #{schema_name}.#{table_name}")
            end
            target_idx = i if c.column_name == old_name
          end
          idx = target_idx || raise Arrow::SchemaError.new("Column #{old_name.inspect} not found in DuckLake table #{schema_name}.#{table_name}")

          new_snap_id = cur.snapshot_id + 1_i64
          old_col = state.columns[idx]
          old_col.end_snapshot = new_snap_id
          state.columns[idx] = old_col

          state.columns << ColumnRecord.new(
            column_id: old_col.column_id,
            begin_snapshot: new_snap_id,
            table_id: old_col.table_id,
            column_order: old_col.column_order,
            column_name: new_name,
            column_type: old_col.column_type,
            nullable: old_col.nullable?,
            initial_default: old_col.initial_default,
          )
          state.snapshots << Snapshot.new(
            snapshot_id: new_snap_id,
            snapshot_time: Time.utc.to_unix_ms,
            schema_version: cur.schema_version + 1_i64,
            next_catalog_id: cur.next_catalog_id,
            next_file_id: cur.next_file_id,
          )
          new_snap_id
        end
      end

      # Drops a column at a new snapshot (`end_snapshot = new_snap_id`), preserving
      # historical visibility for time-travel queries.
      def drop_column(
        schema_name : String,
        table_name : String,
        column_name : String,
      ) : Int64
        @metadata_store.transact do |state|
          cur = state.current_snapshot
          sch = find_schema!(state, schema_name, cur.snapshot_id)
          tbl = find_table!(state, sch.schema_id, table_name, cur.snapshot_id)

          target_idx : Int32? = nil
          state.columns.each_with_index do |c, i|
            next unless c.table_id == tbl.table_id && c.visible_at?(cur.snapshot_id)
            if c.column_name == column_name
              target_idx = i
              break
            end
          end
          idx = target_idx || raise Arrow::SchemaError.new("Column #{column_name.inspect} not found in DuckLake table #{schema_name}.#{table_name}")

          new_snap_id = cur.snapshot_id + 1_i64
          col = state.columns[idx]
          col.end_snapshot = new_snap_id
          state.columns[idx] = col

          state.snapshots << Snapshot.new(
            snapshot_id: new_snap_id,
            snapshot_time: Time.utc.to_unix_ms,
            schema_version: cur.schema_version + 1_i64,
            next_catalog_id: cur.next_catalog_id,
            next_file_id: cur.next_file_id,
          )
          new_snap_id
        end
      end

      # --- Inspection & Metadata Tables ---

      # Returns active `DataFileRecord`s for `schema_name.table_name` at `snapshot_id`
      # (default: latest snapshot), ordered by `file_order`.
      def active_data_files(
        schema_name : String,
        table_name : String,
        snapshot_id : Int64? = nil,
      ) : Array(DataFileRecord)
        @metadata_store.read_state do |state|
          sid = snapshot_id || state.current_snapshot.snapshot_id
          sch = find_schema!(state, schema_name, sid)
          tbl = find_table!(state, sch.schema_id, table_name, sid)
          state.data_files.select { |f| f.table_id == tbl.table_id && f.visible_at?(sid) }.sort_by(&.file_order)
        end
      end

      # Returns active positional `DeleteFileRecord`s for `schema_name.table_name`
      # at `snapshot_id` (default: latest snapshot).
      def active_delete_files(
        schema_name : String,
        table_name : String,
        snapshot_id : Int64? = nil,
      ) : Array(DeleteFileRecord)
        @metadata_store.read_state do |state|
          sid = snapshot_id || state.current_snapshot.snapshot_id
          sch = find_schema!(state, schema_name, sid)
          tbl = find_table!(state, sch.schema_id, table_name, sid)
          state.delete_files.select { |f| f.table_id == tbl.table_id && f.visible_at?(sid) }
        end
      end

      # Returns the `Arrow::Schema` of the named DuckLake system metadata table
      # (see `MetadataTables::TABLE_NAMES`).
      def metadata_table_schema(name : String) : Arrow::Schema
        MetadataTables.schema_for(name)
      end

      # Reads one of the 7 normalized DuckLake metadata tables (`ducklake_snapshot`,
      # `ducklake_schema`, `ducklake_table`, `ducklake_column`, `ducklake_data_file`,
      # `ducklake_delete_file`, `ducklake_file_column_stats`) as an `Arrow::RecordBatch`,
      # or returns `nil` when empty. Caller owns and must `#release` the returned batch.
      #
      # ```
      # if batch = catalog.read_metadata_table("ducklake_data_file", pool: pool)
      #   puts batch.row_count
      #   batch.release
      # end
      # ```
      def read_metadata_table(
        name : String,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Arrow::RecordBatch?
        MetadataTables.read_batch(@metadata_store, name, pool)
      end

      # :nodoc:
      protected def snapshot_history_for_table(table_id : Int64) : Array(Arrow::Dataset::SnapshotInfo)
        @metadata_store.read_state do |state|
          tbl_records = state.tables.select { |t| t.table_id == table_id }
          return [] of Arrow::Dataset::SnapshotInfo if tbl_records.empty?

          history = Array(Arrow::Dataset::SnapshotInfo).new
          prev_id : Int64? = nil
          state.snapshots.each do |snap|
            sid = snap.snapshot_id
            next unless tbl_records.any?(&.visible_at?(sid))

            op = infer_table_operation(state, tbl_records, table_id, sid)
            history << Arrow::Dataset::SnapshotInfo.new(
              id: sid,
              timestamp_ms: snap.snapshot_time,
              parent_id: prev_id,
              operation: op,
            )
            prev_id = sid
          end
          history
        end
      end

      # :nodoc:
      protected def columns_for_table(table_id : Int64, snapshot_id : Int64) : Array(ColumnRecord)
        @metadata_store.read_state { |state| active_columns_for(state, table_id, snapshot_id) }
      end

      # :nodoc:
      protected def data_files_for_table(table_id : Int64, snapshot_id : Int64) : Array(DataFileRecord)
        @metadata_store.read_state do |state|
          state.data_files.select { |f| f.table_id == table_id && f.visible_at?(snapshot_id) }.sort_by(&.file_order)
        end
      end

      # :nodoc:
      protected def delete_files_for_table(table_id : Int64, snapshot_id : Int64) : Array(DeleteFileRecord)
        @metadata_store.read_state do |state|
          state.delete_files.select { |f| f.table_id == table_id && f.visible_at?(snapshot_id) }
        end
      end

      # :nodoc:
      protected def snapshot_scan_state(
        table_id : Int64,
        snapshot_id : Int64,
      ) : {Array(DataFileRecord), Array(ColumnRecord), Hash({Int64, Int64}, FileColumnStats)}
        @metadata_store.read_state do |state|
          files = state.data_files.select { |f| f.table_id == table_id && f.visible_at?(snapshot_id) }.sort_by(&.file_order)
          cols = active_columns_for(state, table_id, snapshot_id)
          stats_map = {} of {Int64, Int64} => FileColumnStats
          if by_file = state.stats_for_table(table_id)
            files.each do |f|
              by_file[f.data_file_id]?.try &.each do |st|
                stats_map[{st.data_file_id, st.column_id}] = st
              end
            end
          end
          {files, cols, stats_map}
        end
      end

      # :nodoc:
      protected def earliest_column_snapshots(table_id : Int64) : Hash(Int64, Int64)
        @metadata_store.read_state do |state|
          earliest = {} of Int64 => Int64
          state.columns.each do |c|
            next unless c.table_id == table_id
            prev = earliest[c.column_id]?
            earliest[c.column_id] = prev ? Math.min(prev, c.begin_snapshot) : c.begin_snapshot
          end
          earliest
        end
      end

      # :nodoc:
      protected def snapshot_scan_plan_state(
        table_id : Int64,
        snapshot_id : Int64,
        need_stats : Bool = true,
        pred_col_names : Set(String)? = nil,
      ) : {Array(DataFileRecord), Array(ColumnRecord), Hash(Int64, Hash(Int64, FileColumnStats)), Array(ColumnRecord), Hash(Int64, Array(DeleteFileRecord))}
        @metadata_store.read_state do |state|
          files = state.data_files.select { |f| f.table_id == table_id && f.visible_at?(snapshot_id) }.sort_by(&.file_order)
          cols = active_columns_for(state, table_id, snapshot_id)
          all_cols = state.columns.select { |c| c.table_id == table_id }
          file_ids = files.map(&.data_file_id).to_set
          stats_by_file = Hash(Int64, Hash(Int64, FileColumnStats)).new
          if need_stats && !files.empty?
            if by_file = state.stats_for_table(table_id)
              target_col_ids : Set(Int64)? = if pnames = pred_col_names
                s = Set(Int64).new
                cols.each { |c| s << c.column_id if pnames.includes?(c.column_name) }
                s
              else
                nil
              end
              files.each do |f|
                by_file[f.data_file_id]?.try &.each do |st|
                  if tcids = target_col_ids
                    next unless tcids.includes?(st.column_id)
                  end
                  per_file = stats_by_file[st.data_file_id]? || (stats_by_file[st.data_file_id] = Hash(Int64, FileColumnStats).new)
                  per_file[st.column_id] = st
                end
              end
            end
          end
          dels_by_file = Hash(Int64, Array(DeleteFileRecord)).new
          unless state.delete_files.empty?
            state.delete_files.each do |df|
              if df.table_id == table_id && df.visible_at?(snapshot_id) && file_ids.includes?(df.data_file_id)
                (dels_by_file[df.data_file_id] ||= [] of DeleteFileRecord) << df
              end
            end
          end
          {files, cols, stats_by_file, all_cols, dels_by_file}
        end
      end

      private def end_tables_unlocked(
        state : MetadataState,
        table_ids : Set(Int64),
        cur_snap_id : Int64,
        new_snap_id : Int64,
      ) : Nil
        state.tables.each_with_index do |t, i|
          if table_ids.includes?(t.table_id) && t.visible_at?(cur_snap_id)
            t.end_snapshot = new_snap_id
            state.tables[i] = t
          end
        end
        state.columns.each_with_index do |c, i|
          if table_ids.includes?(c.table_id) && c.visible_at?(cur_snap_id)
            c.end_snapshot = new_snap_id
            state.columns[i] = c
          end
        end
        state.data_files.each_with_index do |df, i|
          if table_ids.includes?(df.table_id) && df.visible_at?(cur_snap_id)
            df.end_snapshot = new_snap_id
            state.data_files[i] = df
          end
        end
        state.delete_files.each_with_index do |df, i|
          if table_ids.includes?(df.table_id) && df.visible_at?(cur_snap_id)
            df.end_snapshot = new_snap_id
            state.delete_files[i] = df
          end
        end
      end

      private def delete_files_where(
        schema_name : String,
        table_name : String,
        &predicate : DataFileRecord -> Bool
      ) : Int64
        @metadata_store.transact do |state|
          cur = state.current_snapshot
          sch = find_schema!(state, schema_name, cur.snapshot_id)
          tbl = find_table!(state, sch.schema_id, table_name, cur.snapshot_id)
          new_snap_id = cur.snapshot_id + 1_i64

          removed = Set(Int64).new
          state.data_files.each_with_index do |df, i|
            next unless df.table_id == tbl.table_id && df.visible_at?(cur.snapshot_id)
            if yield df
              df.end_snapshot = new_snap_id
              state.data_files[i] = df
              removed << df.data_file_id
            end
          end

          if removed.empty?
            raise NotFoundError.new("No active DuckLake data files matched for deletion in #{schema_name}.#{table_name}")
          end
          state.delete_files.each_with_index do |df, i|
            if removed.includes?(df.data_file_id) && df.table_id == tbl.table_id && df.visible_at?(cur.snapshot_id)
              df.end_snapshot = new_snap_id
              state.delete_files[i] = df
            end
          end

          state.snapshots << Snapshot.new(
            snapshot_id: new_snap_id,
            snapshot_time: Time.utc.to_unix_ms,
            schema_version: cur.schema_version,
            next_catalog_id: cur.next_catalog_id,
            next_file_id: cur.next_file_id,
          )
          new_snap_id
        end
      end

      private def find_schema!(state : MetadataState, name : String, snapshot_id : Int64) : SchemaRecord
        state.schemas.find { |s| s.visible_at?(snapshot_id) && s.schema_name == name } ||
          raise NotFoundError.new("DuckLake schema #{name.inspect} not found at snapshot #{snapshot_id}")
      end

      private def find_table!(state : MetadataState, schema_id : Int64, name : String, snapshot_id : Int64) : TableRecord
        state.tables.find { |t| t.schema_id == schema_id && t.visible_at?(snapshot_id) && t.table_name == name } ||
          raise NotFoundError.new("DuckLake table #{name.inspect} not found at snapshot #{snapshot_id}")
      end

      private def active_columns_for(state : MetadataState, table_id : Int64, snapshot_id : Int64) : Array(ColumnRecord)
        state.columns.select { |c| c.table_id == table_id && c.visible_at?(snapshot_id) }.sort_by(&.column_order)
      end

      private def infer_table_operation(
        state : MetadataState,
        tbl_records : Array(TableRecord),
        table_id : Int64,
        sid : Int64,
      ) : String?
        return "create" if tbl_records.any? { |t| t.begin_snapshot == sid }

        added_data = state.data_files.any? { |f| f.table_id == table_id && f.begin_snapshot == sid }
        ended_data = state.data_files.any? { |f| f.table_id == table_id && f.end_snapshot == sid }
        added_del = state.delete_files.any? { |f| f.table_id == table_id && f.begin_snapshot == sid }
        ended_del = state.delete_files.any? { |f| f.table_id == table_id && f.end_snapshot == sid }

        return "overwrite" if added_data && (ended_data || ended_del)
        return "append" if added_data
        return "delete" if ended_data || added_del || ended_del

        changed_col = state.columns.any? { |c| c.table_id == table_id && (c.begin_snapshot == sid || c.end_snapshot == sid) }
        return "schema_evolution" if changed_col

        nil
      end

      # Rejects batches whose columns cannot be stored as the table's columns. Nullable
      # table columns may be missing.
      private def validate_batches!(cols : Array(ColumnRecord), batches : Array(Arrow::RecordBatch)) : Nil
        first = batches.first?.try(&.schema) || return
        by_name = cols.to_h { |c| {c.column_name, c} }
        first.fields.each do |field|
          col = by_name[field.name]? || raise Arrow::SchemaError.new("Column #{field.name.inspect} does not exist in the DuckLake table")
          type = Types.from_arrow_type(field.data_type)
          next if type == Types.from_arrow_type(col.to_arrow_field.data_type)
          raise Arrow::SchemaError.new("Column #{field.name.inspect} has type #{type}, expected #{col.column_type}")
        end
        raise Arrow::SchemaError.new("Batch has duplicate column names") if first.fields.map(&.name).uniq!.size != first.size

        required = cols.reject(&.nullable?)
        required.each do |col|
          next if first.index_of?(col.column_name)
          raise Arrow::SchemaError.new("Batch lacks the required column #{col.column_name.inspect}")
        end
        batches.each do |batch|
          unless batch.schema.fields.map { |f| {f.name, f.data_type} } == first.fields.map { |f| {f.name, f.data_type} }
            raise Arrow::SchemaError.new("All batches of a write must have the same columns")
          end
          required.each do |col|
            raise Arrow::SchemaError.new("Null value in required column #{col.column_name.inspect}") if selected_null?(batch, col.column_name)
          end
        end
      end

      private def selected_null?(batch : Arrow::RecordBatch, name : String) : Bool
        column = batch[name]
        return false if column.null_count == 0
        selection = batch.selection || return true
        (0...selection.size).any? { |i| column.null?(selection[i].to_i32) }
      end

      # The columns a data file was written with must still be current when it is committed.
      private def ensure_columns_unchanged!(schema_name : String, table_name : String, staged : Array(ColumnRecord), current : Array(ColumnRecord)) : Nil
        return if staged == current
        raise ConflictError.new("The columns of DuckLake table #{schema_name}.#{table_name} changed during the write")
      end

      private def namespace_to_schema(namespace : Array(String)) : String
        namespace.size == 1 ? namespace[0] : namespace.join('.')
      end

      private def build_data_file_path(schema_path : String, table_path : String, file_id : Int64) : String
        Arrow::Dataset::StorePaths.join(@data_prefix, schema_path, table_path, "ducklake-#{file_id}-#{UUID.random}.parquet")
      end

      private def build_delete_file_path(schema_path : String, table_path : String, file_id : Int64) : String
        Arrow::Dataset::StorePaths.join(@data_prefix, schema_path, table_path, "ducklake-delete-#{file_id}-#{UUID.random}.parquet")
      end
    end
  end
end
