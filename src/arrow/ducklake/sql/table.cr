module Arrow
  module DuckLake
    module SQL
      # A table of a `Catalog`, or the table as it was at one snapshot.
      #
      # The handle stays valid when the table is renamed. Each method that changes the table
      # commits one snapshot; see `Catalog#transaction` for several changes in one.
      class Table
        include Arrow::Dataset::WritableTable
        include Arrow::Dataset::VersionedTable

        getter catalog : Catalog
        # Name of the schema when the handle was made.
        getter schema_name : String
        # Name of the table when the handle was made.
        getter table_name : String
        # Identifier of the table, which never changes.
        getter table_id : Int64
        # Snapshot that this handle reads, or `nil` for the newest.
        getter pinned_snapshot_id : Int64?

        # :nodoc:
        def initialize(@catalog, @schema_name, @table_name, @table_id, @pinned_snapshot_id = nil)
        end

        # Returns the snapshot that is read: the pinned or the newest one.
        def effective_snapshot_id : Int64
          @pinned_snapshot_id || @catalog.current_snapshot_id
        end

        # :ditto:
        def current_snapshot_id : Int64?
          effective_snapshot_id
        end

        # Returns the definition of the table: columns, partition keys and sort keys.
        def state(snapshot_id : Int64? = nil) : TableState
          @catalog.backend.read { |conn| load(conn, snapshot_id) }
        end

        private def load(conn : Connection, snapshot_id : Int64? = nil) : TableState
          id = snapshot_id || @pinned_snapshot_id
          at = @catalog.snapshot(conn, id)
          state = if id
                    TableState.load(conn, @catalog.storage, at, @table_id)
                  else
                    @catalog.file_cache.state(@table_id, at) { TableState.load(conn, @catalog.storage, at, @table_id) }
                  end
          state || raise NotFoundError.new("DuckLake table #{@schema_name}.#{@table_name} does not exist at snapshot #{at.snapshot_id}")
        end

        # Returns the files of `state`, which `#load` returned for `snapshot_id`. Those without rows
        # that match `predicates` can be missing.
        private def load_files(conn : Connection, state : TableState, snapshot_id : Int64? = nil, columns : Enumerable(ColumnInfo)? = nil, predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate) : FileSet
          FileSet.load(conn, @catalog, state, columns, latest: (snapshot_id || @pinned_snapshot_id) ? nil : true, predicates: predicates)
        end

        def columns : Array(ColumnInfo)
          state.columns
        end

        # Raises `Arrow::UnsupportedError` if a column has a type without an Arrow counterpart.
        def schema : Arrow::Schema
          state.schema
        end

        # Returns the data files, without rows that the catalog database holds.
        def data_files : Array(DataFileInfo)
          files.files.dup
        end

        # Returns the delete files and deletion vectors.
        def delete_files : Array(DeleteFileInfo)
          files.delete_files.values
        end

        # Returns the files with their deletes, and the rows that the catalog database holds.
        def files : FileSet
          @catalog.backend.read do |conn|
            load_files(conn, load(conn))
          end
        end

        # Returns the number of rows.
        def row_count : Int64
          files = @catalog.backend.read do |conn|
            load_files(conn, load(conn), columns: [] of ColumnInfo)
          end
          # The rows of some files must be looked at to know which of them existed.
          partial = files.files.any?(&.partial_max.try(&.> files.snapshot_id)) || files.delete_files.each_value.any? { |file| files.later_deletes?(file, @catalog) } || !files.files.all? { |file| files.counted?(file) }
          return files.row_count unless partial
          rows = 0_i64
          stream = scan(columns: [] of String)
          begin
            while batch = stream.next_batch
              rows += batch.row_count
              batch.release
            end
          ensure
            stream.close
          end
          rows
        end

        # Returns this table as it was at a snapshot, for reading only.
        def at_snapshot(snapshot_id : Int64) : Table
          Table.new(@catalog, @schema_name, @table_name, @table_id, snapshot_id).tap(&.state)
        end

        # Returns this table as it was at a time in Unix milliseconds, for reading only.
        def as_of(timestamp_ms : Int64) : Table
          at_snapshot(@catalog.snapshot_as_of(Time.unix_ms(timestamp_ms) + 999.microseconds).snapshot_id)
        end

        # Does nothing, since every operation reads the current state.
        def refresh : self
          self
        end

        # Returns the snapshots at which this table exists, oldest first, with what they did to it.
        def snapshot_history : Array(Arrow::Dataset::SnapshotInfo)
          lifetimes = @catalog.backend.read do |conn|
            conn.query("SELECT begin_snapshot, end_snapshot FROM ducklake_table WHERE table_id = ?", [@table_id] of Value).map { |row| {SQL.int(row[0]), SQL.int?(row[1])} }
          end
          previous : Int64? = nil
          @catalog.snapshots.compact_map do |snapshot|
            id = snapshot.snapshot_id
            next unless lifetimes.any? { |first, last| SQL.visible?(first, last, id) }
            info = Arrow::Dataset::SnapshotInfo.new(id: id, timestamp_ms: snapshot.snapshot_time.to_unix_ms, parent_id: previous, operation: operation(snapshot, lifetimes))
            previous = id
            info
          end
        end

        private def operation(snapshot : SnapshotInfo, lifetimes : Array({Int64, Int64?})) : String?
          return "create" if lifetimes.min_of(&.[0]) == snapshot.snapshot_id
          text = snapshot.changes_made || return
          changes = Changes.new.parse(text)
          inserted = {"inserted_into_table", "inlined_insert"}.any? { |kind| changes.includes?(kind, @table_id) }
          deleted = {"deleted_from_table", "inlined_delete"}.any? { |kind| changes.includes?(kind, @table_id) }
          return "overwrite" if inserted && deleted
          return "append" if inserted
          return "delete" if deleted
          return "compact" if {"compacted_table", "merge_adjacent", "rewrite_delete", "inline_flush"}.any? { |kind| changes.includes?(kind, @table_id) }
          "schema_evolution" if changes.includes?("altered_table", @table_id) || lifetimes.any? { |first, _| first == snapshot.snapshot_id }
        end

        # Returns row counts, sizes and column bounds, from the catalog alone. Deleted rows still
        # count towards the bounds and null counts.
        #
        # Of structs, lists and maps, the parts have statistics: `address.city`, `tags.element`,
        # `limits.key` and `limits.value`.
        def statistics : TableStatistics
          @catalog.backend.read do |conn|
            state = load(conn)
            files = load_files(conn, state)
            live = files.files.map(&.data_file_id).to_set
            stats_by_key = {} of {Int64, Int64} => Row
            conn.query("SELECT data_file_id, column_id, null_count, min_value, max_value, value_count FROM ducklake_file_column_stats WHERE table_id = ?", [@table_id] of Value).each do |row|
              fid = SQL.int(row[0])
              stats_by_key[{fid, SQL.int(row[1])}] = row if live.includes?(fid)
            end
            earliest_begin = {} of Int64 => Int64
            state.history.each do |col|
              prev = earliest_begin[col.column_id]?
              earliest_begin[col.column_id] = prev ? Math.min(prev, col.begin_snapshot) : col.begin_snapshot
            end
            min_snapshot = conn.query_one?("SELECT MIN(snapshot_id) FROM ducklake_snapshot").try { |r| SQL.int?(r[0]) }
            columns = state.columns.select(&.supported?)
            inlined = files.inlined.flat_map { |rows| inlined_stats(rows, columns) }.group_by(&.column_id)
            result = {} of String => ColumnStatistics
            each_part(columns, "") do |name, column|
              nulls : Int64? = 0_i64
              low : String? = nil
              high : String? = nil
              bounds_unknown = false
              first_begin = earliest_begin[column.column_id]? || column.begin_snapshot
              files.files.each do |file|
                if row = stats_by_key[{file.data_file_id, column.column_id}]?
                  nc = SQL.size?(row[2])
                  vc = SQL.size?(row[5])
                  nulls = nc ? nulls.try(&.+(nc)) : nil
                  mn, mx = SQL.str?(row[3]), SQL.str?(row[4])
                  unless bounds_unknown
                    if mn && mx
                      low, high = wider(low, high, mn, mx, column)
                    else
                      has_values = vc ? vc > 0 : (file.record_count > 0 && (nc.nil? || nc < file.record_count))
                      if has_values
                        bounds_unknown = true
                        low = nil
                        high = nil
                      end
                    end
                  end
                elsif file.record_count > 0
                  added_after = first_begin > file.begin_snapshot && (min_snapshot.nil? || file.begin_snapshot >= min_snapshot)
                  if added_after && column.parent_column.nil?
                    if default = column.initial_default
                      low, high = wider(low, high, default, default, column) unless bounds_unknown
                    else
                      nulls = nulls.try(&.+(file.record_count))
                    end
                  else
                    nulls = nil
                    bounds_unknown = true
                    low = nil
                    high = nil
                  end
                end
              end
              (inlined[column.column_id]? || [] of FileStats).each do |entry|
                if nc = entry.null_count
                  nulls = nulls.try(&.+(nc))
                else
                  nulls = nil
                end
                unless bounds_unknown
                  if (mn = entry.min) && (mx = entry.max)
                    low, high = wider(low, high, mn, mx, column)
                  elsif (vc = entry.value_count) && vc > 0
                    bounds_unknown = true
                    low = nil
                    high = nil
                  end
                end
              end
              result[name] = ColumnStatistics.new(null_count: nulls, min_value: low, max_value: high)
            end
            TableStatistics.new(row_count: files.row_count, total_byte_size: files.files.sum(0_i64, &.file_size_bytes), file_count: files.files.size, column_statistics: result)
          end
        end

        private def inlined_stats(rows : InlinedRows, columns : Array(ColumnInfo)) : Array(FileStats)
          return [] of FileStats if rows.rows.empty?
          batches = InlinedStream.new(rows, columns, Arrow::Schema.new(columns.map(&.arrow_field.with_nullable(true))), nil, Arrow::MemoryPool.default).collect_batches
          begin
            Stats.collect(columns, batches)
          ensure
            batches.each(&.release)
          end
        end

        # Yields the columns without fields with the names that lead to them.
        private def each_part(columns : Array(ColumnInfo), prefix : String, &block : String, ColumnInfo ->) : Nil
          columns.each do |column|
            name = prefix.empty? && !column.nested? ? column.name : "#{prefix}#{column.name.includes?('.') ? SQL.quote(column.name) : column.name}"
            column.nested? ? each_part(column.children, "#{name}.", &block) : block.call(name, column)
          end
        end

        private def wider(low : String?, high : String?, min : String?, max : String?, column : ColumnInfo) : {String?, String?}
          return {low, high} unless min && max
          return {min, max} unless low && high
          {Stats.merge(low, min, column, -1) || low, Stats.merge(high, max, column, 1) || high}
        end

        # Plans a scan. `predicates` skip files and row groups that have no matching rows, so
        # other rows can still be returned.
        #
        # ```
        # plan = table.plan_scan(columns: ["id"], predicates: [Arrow::Predicate.gt("id", 100_i64)])
        # plan.describe # => "DuckLakeScan(events@7): files=1 pruned_files=3 projection=[id] predicates=1"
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
          raise ArgumentError.new("Cannot specify both projection and columns") if projection && columns
          @catalog.backend.read do |conn|
            state = load(conn, snapshot_id)
            # Tables with some unsupported columns can still be read without them.
            output = if columns
                       columns.map { |name| state.column(name) }
                     elsif projection
                       projection.map { |i| state.columns[i]? || raise IndexError.new("Column index #{i} is out of range") }
                     else
                       state.columns
                     end
            unless predicates.empty?
              predicates = Path.normalize(predicates, Arrow::Schema.new(state.columns.select(&.supported?).map(&.arrow_field)))
            end
            files = load_files(conn, state, snapshot_id, output, predicates)
            kept = files.files
            unless predicates.empty?
              pruner = Pruner.new(conn, state, predicates, files.index)
              kept = kept.reject { |file| pruner.prune?(file) }
            end
            total = files.index.total
            pruned = total - kept.size
            metrics.try(&.record_files_total(total))
            metrics.try(&.record_files_pruned(pruned)) if pruned > 0
            reader = FileReader.new(@catalog, state, kept, FileReader.maps(conn, kept))
            ScanPlan.new(@catalog, reader, files, kept, pruned, output, predicates, limit, metrics, bloom_cache)
          end
        end

        # Plans and opens a scan, see `#plan_scan`.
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
          plan_scan(projection: projection, predicates: predicates, limit: limit, columns: columns, metrics: metrics, bloom_cache: bloom_cache, snapshot_id: snapshot_id)
            .open_stream(pool: pool, cancellation: cancellation, parallel: parallel, metrics: metrics, bloom_cache: bloom_cache)
        end

        # Reads all batches of a scan, see `#plan_scan`. The caller must release each of them.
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
          scan(projection: projection, predicates: predicates, limit: limit, pool: pool, cancellation: cancellation, parallel: parallel,
            columns: columns, metrics: metrics, bloom_cache: bloom_cache, snapshot_id: snapshot_id).collect_batches
        end

        # Appends rows and returns the new snapshot. Columns are matched by name; missing ones get
        # their default. A few rows go to the catalog database instead of a file, see the option
        # `data_inlining_row_limit`.
        def append(batches : Array(Arrow::RecordBatch), pool : Arrow::MemoryPool = Arrow::MemoryPool.default, options : Arrow::Parquet::WriterOptions? = nil) : Int64
          change(pool, options, &.append(batches)).snapshot_id
        end

        # :ditto:
        def append_batches(batches : Array(Arrow::RecordBatch), pool : Arrow::MemoryPool = Arrow::MemoryPool.default, options : Arrow::Parquet::WriterOptions? = nil) : Int64
          append(batches, pool, options)
        end

        # Appends the rows of `stream`, which is closed, and returns the new snapshot.
        def append_stream(stream : Arrow::BatchStream, pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : Int64
          begin
            check_writable
          rescue ex
            stream.close
            raise ex
          end
          super
        end

        # Replaces all rows and returns the new snapshot.
        def overwrite(batches : Array(Arrow::RecordBatch), pool : Arrow::MemoryPool = Arrow::MemoryPool.default, options : Arrow::Parquet::WriterOptions? = nil) : Int64
          change(pool, options, &.overwrite(batches)).snapshot_id
        end

        # :ditto:
        def overwrite_batches(batches : Array(Arrow::RecordBatch), pool : Arrow::MemoryPool = Arrow::MemoryPool.default, options : Arrow::Parquet::WriterOptions? = nil) : Int64
          overwrite(batches, pool, options)
        end

        # Deletes the rows that match `where`, by default all of them.
        #
        # ```
        # table.delete(Arrow::Predicate.lt("id", 100_i64)).deleted # => 100
        # ```
        def delete(where : Arrow::Predicate? = nil, pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : ChangeResult
          change(pool, &.delete(where))
        end

        # Sets columns to constants in the rows that match `where`, by default all of them.
        #
        # ```
        # table.update({"state" => "closed"}, where: Arrow::Predicate.eq("id", 7_i64)).updated # => 1
        # ```
        def update(set : Hash(String, _), where : Arrow::Predicate? = nil, pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : ChangeResult
          change(pool, &.update(set, where))
        end

        # Changes the rows that match `where` with a block. It gets batches of whole rows, and
        # returns a batch with the new values of some columns for the same rows in the same order.
        # The rows keep their row ids.
        def update(where : Arrow::Predicate? = nil, pool : Arrow::MemoryPool = Arrow::MemoryPool.default, &block : Arrow::RecordBatch -> Arrow::RecordBatch) : ChangeResult
          change(pool) { |change| change.update(where, &block) }
        end

        # Updates the rows whose values in the columns `on` equal those of a row in `source`, and
        # inserts the other rows of `source`. Null keys equal nothing.
        #
        # Updates set all columns of `source`. Raises `DuckLakeError` if several rows of `source`
        # match one row of the table.
        def upsert(source : Array(Arrow::RecordBatch), on keys : Array(String), pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : ChangeResult
          change(pool) { |change| change.merge(source, keys, &.when_matched_update.when_not_matched_insert) }
        end

        # Merges `source` into the table by the clauses that the block sets up, like `MERGE INTO`:
        # for every row the first clause that applies is used.
        #
        # ```
        # table.merge([changes], on: ["id"]) do |merge|
        #   merge.when_matched_delete(where: Arrow::Predicate.eq("source.deleted", true))
        #   merge.when_matched_update(columns: ["amount"])
        #   merge.when_not_matched_insert
        # end
        # ```
        def merge(source : Array(Arrow::RecordBatch), on keys : Array(String), pool : Arrow::MemoryPool = Arrow::MemoryPool.default, & : MergeClauses ->) : ChangeResult
          clauses = MergeClauses.new
          yield clauses
          change(pool, &.merge(source, keys, clauses))
        end

        # Runs one change until it does not conflict with other writers.
        private def change(pool : Arrow::MemoryPool, options : Arrow::Parquet::WriterOptions? = nil, & : TableEditor ->) : ChangeResult
          check_writable
          @catalog.apply(pool) { |transaction| yield transaction.editor(@table_id, options) }
        end

        private def check_writable : Nil
          if id = @pinned_snapshot_id
            raise DuckLakeError.new("DuckLake table #{@schema_name}.#{@table_name} is read-only at snapshot #{id}")
          end
        end

        # :nodoc:
        #
        # Raises `Arrow::SchemaError` if the column has a null at the snapshot.
        def check_no_nulls(name : String, snapshot_id : Int64, pool : Arrow::MemoryPool) : Nil
          stream = scan(columns: [name], predicates: [Arrow::Predicate.is_null(name)], pool: pool, snapshot_id: snapshot_id)
          begin
            while batch = stream.next_batch
              found = SQL.nulls?(batch, 0)
              batch.release
              raise Arrow::SchemaError.new("Column #{name.inspect} has null values") if found
            end
          ensure
            stream.close
          end
        end

        # Adds a column, see `Catalog#add_column`.
        def add_column(name : String, type : Arrow::DataType, nullable : Bool = true, default = nil) : Int64
          @catalog.add_column(@schema_name, @table_name, name, type, nullable, default)
        end

        # :ditto:
        def add_column(field : Arrow::Field, default = nil) : Int64
          @catalog.add_column(@schema_name, @table_name, field, default)
        end

        # Adds a field to a struct, see `Catalog#add_field`.
        def add_field(parent : String, field : Arrow::Field, default = nil) : Int64
          @catalog.add_field(@schema_name, @table_name, parent, field, default)
        end

        # Renames a column.
        def rename_column(name : String, new_name : String) : Int64
          @catalog.rename_column(@schema_name, @table_name, name, new_name)
        end

        # Drops a column.
        def drop_column(name : String) : Int64
          @catalog.drop_column(@schema_name, @table_name, name)
        end

        # Changes the type of a column, see `Catalog#change_column_type`.
        def change_column_type(name : String, type : Arrow::DataType | Arrow::Field) : Int64
          @catalog.change_column_type(@schema_name, @table_name, name, type)
        end
      end

      # :nodoc:
      #
      # Returns `true` if a selected row of the column has no value.
      def self.nulls?(batch : Arrow::RecordBatch, column : Int32) : Bool
        array = batch[column]
        return false if array.null_count == 0
        selection = batch.selection
        return true unless selection
        selection.size.times.any? { |i| array.null?(selection[i].to_i32) }
      end
    end
  end
end
