module Arrow
  module DuckLake
    # Arrow-native handle to a DuckLake table (at the latest snapshot or pinned to a
    # specific historical snapshot for time-travel queries). Implements
    # `Arrow::Dataset::WritableTable`.
    class Table
      include Arrow::Dataset::WritableTable

      getter catalog : Catalog
      getter schema_name : String
      getter table_name : String
      getter table_id : Int64
      getter pinned_snapshot_id : Int64?

      def initialize(
        @catalog : Catalog,
        @schema_name : String,
        @table_name : String,
        @table_id : Int64,
        @pinned_snapshot_id : Int64? = nil,
      )
      end

      def effective_snapshot_id : Int64
        @pinned_snapshot_id || @catalog.current_snapshot_id
      end

      def columns : Array(ColumnRecord)
        @catalog.columns_for_table(@table_id, effective_snapshot_id)
      end

      def schema : Arrow::Schema
        Arrow::Schema.new(columns.map(&.to_arrow_field))
      end

      def data_files : Array(DataFileRecord)
        @catalog.data_files_for_table(@table_id, effective_snapshot_id)
      end

      def delete_files : Array(DeleteFileRecord)
        @catalog.delete_files_for_table(@table_id, effective_snapshot_id)
      end

      def at_snapshot(snapshot_id : Int64) : Table
        @catalog.table_at_snapshot(@schema_name, @table_name, snapshot_id)
      end

      def statistics : TableStatistics
        snap_id = effective_snapshot_id
        files, cols, stats_map = @catalog.snapshot_scan_state(@table_id, snap_id)
        total_rows = files.sum(&.record_count)
        total_bytes = files.sum(&.file_size_bytes)
        col_stats = {} of String => ColumnStatistics
        cols.each do |c|
          nulls = 0_i64
          min_v : String? = nil
          max_v : String? = nil
          files.each do |f|
            if st = stats_map[{f.data_file_id, c.column_id}]?
              nulls += st.null_count
              if mv = st.min_value
                min_v = merge_bound(min_v, mv, c.column_type, want_min: true)
              end
              if xv = st.max_value
                max_v = merge_bound(max_v, xv, c.column_type, want_min: false)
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

      def plan_scan(
        projection : Array(Int32)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        limit : Int64? = nil,
        snapshot_id : Int64? = nil,
      ) : ScanPlan
        snap_id = snapshot_id || effective_snapshot_id
        has_preds = !predicates.empty?
        pred_col_names = has_preds ? FilePruner.collect_predicate_columns(predicates) : nil
        files, cols, stats_by_file, all_col_versions, dels_by_file = @catalog.snapshot_scan_plan_state(
          @table_id,
          snap_id,
          need_stats: has_preds,
          pred_col_names: pred_col_names,
        )
        full_schema = Arrow::Schema.new(cols.map(&.to_arrow_field))

        kept = if has_preds
                 cols_by_name = Hash(String, ColumnRecord).new(initial_capacity: cols.size)
                 cols.each { |c| cols_by_name[c.column_name] = c }
                 empty_stats = {} of Int64 => FileColumnStats
                 out_kept = Array(DataFileRecord).new(files.size)
                 pruned = 0
                 files.each do |df|
                   file_stats = stats_by_file[df.data_file_id]? || empty_stats
                   if FilePruner.can_prune?(df, cols_by_name, file_stats, predicates)
                     pruned += 1
                     next
                   end
                   out_kept << df
                 end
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
          projection: projection,
          predicates: predicates,
          limit: limit,
          meta_cache: @catalog.parquet_meta_cache,
        )
      end

      def scan_plan(
        projection : Array(Int32)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        limit : Int64? = nil,
        snapshot_id : Int64? = nil,
      ) : ScanPlan
        plan_scan(
          projection: projection,
          predicates: predicates,
          limit: limit,
          snapshot_id: snapshot_id,
        )
      end

      def scan(
        projection : Array(Int32)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        limit : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
        parallel : Bool = true,
        bloom_cache : Arrow::Parquet::BloomFilterCache? = nil,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        snapshot_id : Int64? = nil,
      ) : Arrow::BatchStream
        plan_scan(projection: projection, predicates: predicates, limit: limit, snapshot_id: snapshot_id)
          .open_stream(
            pool: pool,
            cancellation: cancellation,
            parallel: parallel,
            bloom_cache: bloom_cache,
            metrics: metrics,
          )
      end

      def open_stream(
        projection : Array(Int32)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        limit : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
        parallel : Bool = true,
        bloom_cache : Arrow::Parquet::BloomFilterCache? = nil,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        snapshot_id : Int64? = nil,
      ) : Arrow::BatchStream
        scan(
          projection: projection,
          predicates: predicates,
          limit: limit,
          pool: pool,
          cancellation: cancellation,
          parallel: parallel,
          bloom_cache: bloom_cache,
          metrics: metrics,
          snapshot_id: snapshot_id,
        )
      end

      def read_batches(
        projection : Array(Int32)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        limit : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
        parallel : Bool = true,
        bloom_cache : Arrow::Parquet::BloomFilterCache? = nil,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        snapshot_id : Int64? = nil,
      ) : Array(Arrow::RecordBatch)
        scan(
          projection: projection,
          predicates: predicates,
          limit: limit,
          pool: pool,
          cancellation: cancellation,
          parallel: parallel,
          bloom_cache: bloom_cache,
          metrics: metrics,
          snapshot_id: snapshot_id,
        ).collect_batches
      end

      def append(
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : Int64
        append_batches(batches, pool: pool, options: options)
      end

      def append_batches(
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : Int64
        ensure_writable!
        @catalog.append_batches(@schema_name, @table_name, batches, pool, options)
      end

      def overwrite_batches(
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : Int64
        ensure_writable!
        @catalog.overwrite_batches(@schema_name, @table_name, batches, pool, options)
      end

      def add_column(
        name : String,
        data_type : Arrow::DataType,
        nullable : Bool = true,
        initial_default : String? = nil,
      ) : Int64
        ensure_writable!
        @catalog.add_column(@schema_name, @table_name, name, data_type, nullable: nullable, initial_default: initial_default)
      end

      def add_column(field : Arrow::Field, initial_default : String? = nil) : Int64
        ensure_writable!
        @catalog.add_column(@schema_name, @table_name, field, initial_default: initial_default)
      end

      def rename_column(old_name : String, new_name : String) : Int64
        ensure_writable!
        @catalog.rename_column(@schema_name, @table_name, old_name, new_name)
      end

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
    # metadata architecture with pluggable transactional `MetadataStore`,
    # Parquet data and positional delete storage on any `::ObjectStore`, full ACID
    # snapshot time-travel, column-ID-preserving schema evolution (`add_column`,
    # `rename_column`, `drop_column`), file-level min/max statistics pruning,
    # snapshot expiration, and Arrow metadata table readers.
    class Catalog
      getter data_store : ::ObjectStore
      getter data_prefix : String
      getter metadata_store : MetadataStore
      getter parquet_meta_cache : ParquetMetaCache

      def initialize(
        @data_store : ::ObjectStore,
        data_prefix : String = "ducklake",
        @metadata_store : MetadataStore = MemoryMetadataStore.new,
      )
        @data_prefix = data_prefix.rstrip('/')
        @parquet_meta_cache = ParquetMetaCache.new
      end

      # Convenience constructor backed by JSON-checkpointed `ObjectStoreMetadataStore`.
      def self.open(
        store : ::ObjectStore,
        data_prefix : String = "ducklake",
        metadata_path : String? = nil,
      ) : Catalog
        clean = data_prefix.rstrip('/')
        mpath = metadata_path || (clean.empty? ? "ducklake_metadata.json" : "#{clean}/ducklake_metadata.json")
        meta_store = ObjectStoreMetadataStore.new(store, mpath)
        new(store, clean, meta_store)
      end

      def current_snapshot_id : Int64
        @metadata_store.read_state(&.current_snapshot.snapshot_id)
      end

      def snapshots : Array(Snapshot)
        @metadata_store.read_state(&.snapshots.dup)
      end

      def reload : Nil
        @metadata_store.reload
      end

      # --- Schema CRUD ---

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

      def list_schemas(snapshot_id : Int64? = nil) : Array(SchemaRecord)
        @metadata_store.read_state do |state|
          sid = snapshot_id || state.current_snapshot.snapshot_id
          state.schemas.select(&.visible_at?(sid))
        end
      end

      def schema_names(snapshot_id : Int64? = nil) : Array(String)
        list_schemas(snapshot_id).map(&.schema_name)
      end

      def schema?(name : String, snapshot_id : Int64? = nil) : SchemaRecord?
        @metadata_store.read_state do |state|
          sid = snapshot_id || state.current_snapshot.snapshot_id
          state.schemas.find { |s| s.visible_at?(sid) && s.schema_name == name }
        end
      end

      # --- Table CRUD ---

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

      def list_tables(schema_name : String, snapshot_id : Int64? = nil) : Array(TableRecord)
        @metadata_store.read_state do |state|
          sid = snapshot_id || state.current_snapshot.snapshot_id
          sch = state.schemas.find { |s| s.visible_at?(sid) && s.schema_name == schema_name }
          return [] of TableRecord unless sch
          state.tables.select { |t| t.schema_id == sch.schema_id && t.visible_at?(sid) }
        end
      end

      def table_names(schema_name : String, snapshot_id : Int64? = nil) : Array(String)
        list_tables(schema_name, snapshot_id).map(&.table_name)
      end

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

      def table(schema_name : String, table_name : String) : Table
        table?(schema_name, table_name) ||
          raise NotFoundError.new("DuckLake table #{schema_name}.#{table_name} not found")
      end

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

        write_schema = batches.first?.try(&.schema) || Arrow::Schema.new(cols.map(&.to_arrow_field))
        est_rows = batches.sum(&.row_count)
        init_cap = Math.min(4_194_304, Math.max(65_536, est_rows * Math.max(1, write_schema.size) * 4))
        parquet_io = IO::Memory.new(init_cap)
        Arrow::Parquet::Writer.write_batches(batches, write_schema, parquet_io, pool, options)
        parquet_bytes = parquet_io.to_slice

        rel_path = build_data_file_path(sch_rec.path, tbl_rec.path, pre_file_id)
        @data_store.put(rel_path, parquet_bytes)

        @metadata_store.transact do |state|
          cur = state.current_snapshot
          sch = find_schema!(state, schema_name, cur.snapshot_id)
          tbl = find_table!(state, sch.schema_id, table_name, cur.snapshot_id)
          cur_cols = active_columns_for(state, tbl.table_id, cur.snapshot_id)
          new_snap_id = cur.snapshot_id + 1_i64
          file_id = cur.next_file_id

          row_count, col_stats = StatsCollector.collect(file_id, tbl.table_id, cur_cols, batches)
          existing_files = state.data_files.select { |f| f.table_id == tbl.table_id && f.visible_at?(cur.snapshot_id) }
          row_id_start = existing_files.sum(&.record_count)
          file_order = existing_files.size.to_i64

          state.data_files << DataFileRecord.new(
            data_file_id: file_id,
            table_id: tbl.table_id,
            begin_snapshot: new_snap_id,
            file_order: file_order,
            path: rel_path,
            record_count: row_count,
            file_size_bytes: parquet_bytes.size.to_i64,
            row_id_start: row_id_start,
          )
          col_stats.each { |st| state.file_column_stats << st }

          state.snapshots << Snapshot.new(
            snapshot_id: new_snap_id,
            snapshot_time: Time.utc.to_unix_ms,
            schema_version: cur.schema_version,
            next_catalog_id: cur.next_catalog_id,
            next_file_id: file_id + 1_i64,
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

        has_rows = batches.any? { |b| b.row_count > 0 }
        rel_path : String? = nil
        parquet_bytes = Bytes.empty

        if has_rows
          write_schema = batches.first?.try(&.schema) || Arrow::Schema.new(cols.map(&.to_arrow_field))
          parquet_io = IO::Memory.new(65_536)
          Arrow::Parquet::Writer.write_batches(batches, write_schema, parquet_io, pool, options)
          parquet_bytes = parquet_io.to_slice
          path = build_data_file_path(sch_rec.path, tbl_rec.path, pre_file_id)
          @data_store.put(path, parquet_bytes)
          rel_path = path
        end

        @metadata_store.transact do |state|
          cur = state.current_snapshot
          sch = find_schema!(state, schema_name, cur.snapshot_id)
          tbl = find_table!(state, sch.schema_id, table_name, cur.snapshot_id)
          cur_cols = active_columns_for(state, tbl.table_id, cur.snapshot_id)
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
              file_size_bytes: parquet_bytes.size.to_i64,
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

      # Marks matching active data files as deleted (`end_snapshot = new_snap_id`)
      # while preserving historical snapshots intact for time-travel queries.
      def delete_files(
        schema_name : String,
        table_name : String,
        file_ids : Array(Int64),
      ) : Int64
        targets = file_ids.to_set
        delete_files_where(schema_name, table_name) { |df| targets.includes?(df.data_file_id) }
      end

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

        sorted_pos = positions.uniq.sort
        del_schema = Arrow::Schema.new([
          Arrow::Field.new("file_path", Arrow::DataType.utf8_view, nullable: false),
          Arrow::Field.new("pos", Arrow::DataType.int64, nullable: false),
        ])
        del_batch = Arrow::RecordBatch.new(del_schema, [
          Arrow::Utf8ViewArray.from_values(Array(String).new(sorted_pos.size, data_file.path), pool: pool),
          Arrow::Int64Array.from_values(sorted_pos, pool: pool),
        ] of Arrow::ColumnArray)

        parquet_bytes = begin
          io = IO::Memory.new(4096)
          Arrow::Parquet::Writer.write_batches([del_batch], del_schema, io, pool, options)
          io.to_slice
        ensure
          del_batch.release
        end

        rel_path = build_delete_file_path(sch_rec.path, tbl_rec.path, pre_file_id)
        @data_store.put(rel_path, parquet_bytes)

        add_delete_file(
          schema_name,
          table_name,
          data_file_id,
          rel_path,
          sorted_pos.size.to_i64,
          parquet_bytes.size.to_i64,
        )
      end

      # Expires snapshots strictly older than `older_than_snapshot_id` (always retaining
      # the latest snapshot), compacting superseded metadata rows and optionally deleting
      # orphaned data/delete files from `@data_store`. Returns count of expired snapshots.
      def expire_snapshots(
        older_than_snapshot_id : Int64,
        delete_orphan_files : Bool = false,
      ) : Int32
        orphan_paths = [] of String
        expired_count = @metadata_store.transact do |state|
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
          removed
        end

        if delete_orphan_files && !orphan_paths.empty?
          existing = orphan_paths.select { |p| @data_store.exists?(p) }
          @data_store.delete_many(existing) unless existing.empty?
        end
        expired_count
      end

      # --- Schema Evolution (by permanent `column_id`) ---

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

      def add_column(
        schema_name : String,
        table_name : String,
        field : Arrow::Field,
        initial_default : String? = nil,
      ) : Int64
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

      def metadata_table_schema(name : String) : Arrow::Schema
        MetadataTables.schema_for(name)
      end

      def read_metadata_table(
        name : String,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Arrow::RecordBatch?
        MetadataTables.read_batch(@metadata_store, name, pool)
      end

      protected def columns_for_table(table_id : Int64, snapshot_id : Int64) : Array(ColumnRecord)
        @metadata_store.read_state { |state| active_columns_for(state, table_id, snapshot_id) }
      end

      protected def data_files_for_table(table_id : Int64, snapshot_id : Int64) : Array(DataFileRecord)
        @metadata_store.read_state do |state|
          state.data_files.select { |f| f.table_id == table_id && f.visible_at?(snapshot_id) }.sort_by(&.file_order)
        end
      end

      protected def delete_files_for_table(table_id : Int64, snapshot_id : Int64) : Array(DeleteFileRecord)
        @metadata_store.read_state do |state|
          state.delete_files.select { |f| f.table_id == table_id && f.visible_at?(snapshot_id) }
        end
      end

      protected def snapshot_scan_state(
        table_id : Int64,
        snapshot_id : Int64,
      ) : {Array(DataFileRecord), Array(ColumnRecord), Hash({Int64, Int64}, FileColumnStats)}
        @metadata_store.read_state do |state|
          files = state.data_files.select { |f| f.table_id == table_id && f.visible_at?(snapshot_id) }.sort_by(&.file_order)
          cols = active_columns_for(state, table_id, snapshot_id)
          file_ids = files.map(&.data_file_id).to_set
          stats_map = {} of {Int64, Int64} => FileColumnStats
          state.file_column_stats.each do |st|
            if st.table_id == table_id && file_ids.includes?(st.data_file_id)
              stats_map[{st.data_file_id, st.column_id}] = st
            end
          end
          {files, cols, stats_map}
        end
      end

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
          if need_stats && !file_ids.empty?
            target_col_ids : Set(Int64)? = if pnames = pred_col_names
              s = Set(Int64).new
              cols.each { |c| s << c.column_id if pnames.includes?(c.column_name) }
              s
            else
              nil
            end
            state.file_column_stats.each do |st|
              next unless st.table_id == table_id
              if tcids = target_col_ids
                next unless tcids.includes?(st.column_id)
              end
              next unless file_ids.includes?(st.data_file_id)
              per_file = stats_by_file[st.data_file_id]? || (stats_by_file[st.data_file_id] = Hash(Int64, FileColumnStats).new)
              per_file[st.column_id] = st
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

          matched = 0
          state.data_files.each_with_index do |df, i|
            next unless df.table_id == tbl.table_id && df.visible_at?(cur.snapshot_id)
            if yield df
              df.end_snapshot = new_snap_id
              state.data_files[i] = df
              matched += 1
            end
          end

          if matched == 0
            raise NotFoundError.new("No active DuckLake data files matched for deletion in #{schema_name}.#{table_name}")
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

      private def build_data_file_path(schema_path : String, table_path : String, file_id : Int64) : String
        fname = "ducklake-#{file_id}-#{UUID.random}.parquet"
        parts = [@data_prefix, schema_path.strip('/'), table_path.strip('/'), fname].reject(&.empty?)
        parts.join('/')
      end

      private def build_delete_file_path(schema_path : String, table_path : String, file_id : Int64) : String
        fname = "ducklake-delete-#{file_id}-#{UUID.random}.parquet"
        parts = [@data_prefix, schema_path.strip('/'), table_path.strip('/'), fname].reject(&.empty?)
        parts.join('/')
      end
    end
  end
end
