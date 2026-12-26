module Arrow
  module DuckLake
    module SQL
      # :nodoc:
      #
      # Copies a lake with a JSON catalog, `DuckLake::Catalog`, into an SQL catalog.
      #
      # Data files stay where they are and are shared by both catalogs. All snapshots, and the
      # definitions and rows at each of them, stay the same.
      class Importer
        # A data file of the source with what the new catalog says about it.
        private class ImportedFile
          getter id : Int64
          getter table : ImportedTable
          getter record : DataFileRecord
          getter file : NewFile
          property deletes : NewDeletes?
          property deletes_id : Int64 = 0_i64

          def initialize(@table, @record, @file)
            @id = @record.data_file_id
          end
        end

        private class ImportedTable
          getter record : TableRecord
          getter state : TableState
          getter writer : FileWriter
          getter files = [] of ImportedFile

          def initialize(@record, @state, @writer)
          end
        end

        @source_state : MetadataState

        def initialize(@source : DuckLake::Catalog, @catalog : Catalog, @pool : Arrow::MemoryPool)
          @source_state = @source.metadata_store.read_state(&.deep_copy)
          @tables = {} of Int64 => ImportedTable
        end

        def run : Nil
          check_names
          @source_state.tables.each { |table| @tables[table.table_id] ||= prepare(table) }
          prepare_files
          prepare_deletes
          @catalog.backend.write do |conn|
            raise AlreadyExistsError.new("The #{@catalog.backend.name} database already has a DuckLake catalog") if conn.table_exists?("ducklake_metadata")
            Layout.create(@catalog.backend, conn, @catalog.storage.data_path)
            %w(ducklake_snapshot ducklake_snapshot_changes ducklake_schema).each { |table| conn.exec("DELETE FROM #{table}") }
            write(conn)
            create_main(conn)
            @source.reload
            unless @source.current_snapshot_id == @source_state.current_snapshot.snapshot_id
              raise ConflictError.new("The JSON catalog changed during the migration; stop its writers first")
            end
          end
        rescue ex : CommitUnknownError
          raise ex
        rescue ex
          @tables.each_value(&.writer.discard)
          raise ex
        end

        # The JSON catalog tells names apart by case, unlike other DuckLake clients.
        private def check_names : Nil
          check_distinct(@source_state.schemas.map { |s| {0_i64, s.schema_name, s.begin_snapshot, s.end_snapshot} }, "schemas")
          check_distinct(@source_state.tables.map { |t| {t.schema_id, t.table_name, t.begin_snapshot, t.end_snapshot} }, "tables")
          check_distinct(@source_state.columns.map { |c| {c.table_id, c.column_name, c.begin_snapshot, c.end_snapshot} }, "columns")
        end

        private def check_distinct(names : Array({Int64, String, Int64, Int64?}), kind : String) : Nil
          names.group_by { |parent, name, _, _| {parent, name.downcase} }.each_value do |group|
            group.each_combination(2) do |(a, b)|
              next unless a[2] < (b[3] || Int64::MAX) && b[2] < (a[3] || Int64::MAX)
              raise ConflictError.new("The #{kind} #{a[1].inspect} and #{b[1].inspect} have the same name for SQL clients; rename one before the migration and expire the snapshots with both")
            end
          end
        end

        private def prepare(table : TableRecord) : ImportedTable
          versions = @source_state.columns.select(&.table_id.== table.table_id).sort_by! { |c| {c.column_order, c.begin_snapshot} }.map { |c| column(c) }
          schema = @source_state.schemas.find { |s| s.schema_id == table.schema_id } || raise DuckLakeError.new("Corrupt DuckLake metadata: table #{table.table_name.inspect} has no schema")
          path = "#{@catalog.storage.data_path}#{directory(schema.path)}#{directory(table.path)}"
          info = TableInfo.new(table.table_id, table.schema_id, table.table_name, table.table_uuid, path, table.begin_snapshot)
          last = (table.end_snapshot || Int64::MAX) - 1
          state = TableState.new(latest, info, versions.select(&.visible_at?(last)), versions, nil, [] of SortKey)
          ImportedTable.new(table, state, writer(state))
        end

        private def writer(state : TableState) : FileWriter
          settings = Settings.new({"target_file_size" => Int64::MAX.to_s})
          FileWriter.new(@catalog.storage, state, settings, @pool)
        end

        private def directory(path : String) : String
          path.empty? || path.ends_with?('/') ? path : "#{path}/"
        end

        private def column(record : ColumnRecord) : ColumnInfo
          type = Types.to_arrow_type(record.column_type)
          column = ColumnInfo.new(record.column_id, record.begin_snapshot, record.end_snapshot, record.column_name, ColumnTypes.from_arrow(type), nullable: record.nullable?)
          default = record.initial_default.try { |text| Defaults.format(value(text, type), column) } || return column
          ColumnInfo.new(record.column_id, record.begin_snapshot, record.end_snapshot, record.column_name, column.type, default, nullable: record.nullable?)
        end

        # The JSON catalog keeps dates and timestamps as integers.
        private def value(text : String, type : Arrow::DataType) : Scalar
          number = text.to_i64? if type.kind.date32? || type.kind.timestamp?
          return type.kind.date32? ? number.to_i32 : number if number
          return text.to_slice if type.kind.binary_view?
          parsed = Text.parse?(text, type)
          raise DuckLakeError.new("Corrupt DuckLake metadata: #{text.inspect} is not a value of type #{type}") if parsed.nil?
          parsed
        end

        private def latest : SnapshotInfo
          snapshot(@source_state.current_snapshot)
        end

        private def snapshot(record : Snapshot) : SnapshotInfo
          SnapshotInfo.new(record.snapshot_id, Time.unix_ms(record.snapshot_time), record.schema_version, record.next_catalog_id, record.next_file_id)
        end

        private def prepare_files : Nil
          storage = @catalog.storage
          @catalog.footers.load(@source_state.data_files.map { |file| {file.path, file.file_size_bytes, nil.as(Int64?)} })
          stats = @source_state.file_column_stats.group_by(&.data_file_id)
          @source_state.data_files.each do |record|
            table = @tables[record.table_id]? || raise DuckLakeError.new("Corrupt DuckLake metadata: data file #{record.path.inspect} has no table")
            footer = @catalog.footers.get(record.path, record.file_size_bytes, nil)
            unless footer.metadata.num_rows == record.record_count
              raise DuckLakeError.new("DuckLake data file #{record.path.inspect} has #{footer.metadata.num_rows} rows instead of #{record.record_count}")
            end
            columns = table.state.columns_at(record.begin_snapshot)
            present, omitted = columns.partition { |column| footer.schema.index_of?(column.name) }
            mapping = present.map { |column| FileReader::MappedColumn.new(column.name, column.column_id, false) }
            size = record.file_size_bytes > 0 ? record.file_size_bytes : storage.size("#{storage.root}#{record.path}")
            file = if omitted.any?(&.initial_default)
                     rewrite(table, record, columns, mapping, size)
                   else
                     path = "#{storage.root}#{record.path}"
                     entries = (stats[record.data_file_id]? || [] of FileColumnStats).compact_map { |entry| file_stats(entry, columns, footer, record) }
                     NewFile.new(path, record.record_count, size, footer.footer_size, footer.metadata.row_groups.size, entries).tap(&.mapping=(mapping))
                   end
            table.files << ImportedFile.new(table, record, file)
          end
        end

        # A batch without a column stored NULL for it. A column missing from a file has its default
        # in DuckLake, so the file needs the column.
        private def rewrite(table : ImportedTable, record : DataFileRecord, columns : Array(ColumnInfo), mapping : Array(FileReader::MappedColumn), size : Int64) : NewFile
          plain = columns.map { |c| ColumnInfo.new(c.column_id, c.begin_snapshot, c.end_snapshot, c.name, c.type, nullable: c.nullable?) }
          info = table.state.info
          state = TableState.new(latest, info, plain, plain, nil, [] of SortKey)
          file = DataFileInfo.new(0_i64, record.begin_snapshot, nil, "#{@catalog.storage.root}#{record.path}", record.record_count, size, nil, nil, nil, 0_i64, nil)
          stream = FileReader.new(@catalog, state, [file], { {0_i64, mapping} }.to_h).open(file, plain, @pool)
          batches = [] of Arrow::RecordBatch
          begin
            while batch = stream.next_batch
              batches << batch
            end
            writer = writer(state)
            result = writer.write_ordered(RowSet.new(batches))
            table.writer.written.concat(writer.written)
            result[0]
          ensure
            stream.close
            batches.each(&.release)
          end
        end

        private def file_stats(entry : FileColumnStats, columns : Array(ColumnInfo), footer : Footer::Info, record : DataFileRecord) : FileStats?
          column = columns.find { |c| c.column_id == entry.column_id } || return
          type = column.arrow_type
          index = footer.schema.index_of?(column.name)
          size = index ? footer.metadata.row_groups.sum(0_i64) { |group| group.columns[index]?.try(&.total_compressed_size) || 0_i64 } : 0_i64
          values = index ? (entry.value_count - entry.null_count).clamp(0_i64, record.record_count) : 0_i64
          min, max = {entry.min_value, entry.max_value}.map { |text| text.try { |bound| Stats.text(value(bound, type), column) } }
          min = max = nil unless min && max
          # it is not known whether a float column has NaN
          FileStats.new(column.column_id, values, record.record_count - values, min, max, nil, size)
        end

        # The files of the JSON catalog add up, but in DuckLake the newest one replaces the others.
        private def prepare_deletes : Nil
          files = @tables.each_value.flat_map(&.files).to_h { |file| {file.id, file} }
          @source_state.delete_files.group_by(&.data_file_id).each do |id, records|
            file = files[id]? || next
            deleted = {} of Int64 => Int64
            records.sort_by(&.begin_snapshot).each do |record|
              raise NotFoundError.new("DuckLake delete file #{record.path.inspect} does not exist") unless @catalog.storage.exists?("#{@catalog.storage.root}#{record.path}")
              positions = SQL.data_errors do
                Arrow::Dataset::PositionalDeletes.load_single_file_positions(@catalog.storage.store, [{record.path, record.file_size_bytes}], pool: @pool)
              end
              positions.try &.each { |position| deleted[position] ||= record.begin_snapshot if 0 <= position < file.record.record_count }
            end
            next if deleted.empty?
            positions = deleted.keys.sort!
            info = DataFileInfo.new(id, file.record.begin_snapshot, nil, file.file.path, file.record.record_count, file.file.size, nil, nil, nil, nil, nil)
            file.deletes = file.table.writer.write_deletes(info, positions, positions.map { |position| deleted[position] })
            file.deletes_id = records.min_of(&.delete_file_id)
          end
        end

        private def write(conn : Connection) : Nil
          commit = Commit.new(@catalog, conn, latest)
          write_definitions(commit)
          @tables.each_value { |table| write_rows(commit, table) }
          # the last snapshot has the identifiers that the import used too
          next_file_id = commit.file_id
          changes = changes()
          last = latest
          rows = @source_state.snapshots.map do |record|
            file_id = record.snapshot_id == last.snapshot_id ? next_file_id : record.next_file_id
            [record.snapshot_id, SQL.time_text(Time.unix_ms(record.snapshot_time)), record.schema_version, record.next_catalog_id, file_id] of Value
          end
          commit.insert("ducklake_snapshot", ["snapshot_id", "snapshot_time", "schema_version", "next_catalog_id", "next_file_id"], rows)
          commit.insert("ducklake_snapshot_changes", ["snapshot_id", "changes_made"], @source_state.snapshots.map { |record| [record.snapshot_id, changes[record.snapshot_id]?.to_s] of Value })
        end

        # SQL clients look for tables in it by default.
        private def create_main(conn : Connection) : Nil
          commit = Commit.new(@catalog, conn, @catalog.latest(conn))
          Definer.new(commit).create_schema("main", nil, true, UUID.v7.to_s)
          commit.finish_definitions
          commit.close(nil, nil, nil) unless commit.changes.empty?
        end

        private def write_definitions(commit : Commit) : Nil
          commit.insert("ducklake_schema", ["schema_id", "schema_uuid", "begin_snapshot", "end_snapshot", "schema_name", "path", "path_is_relative"], @source_state.schemas.map { |record|
            [record.schema_id, record.schema_uuid, record.begin_snapshot, record.end_snapshot, record.schema_name, directory(record.path), true] of Value
          })
          commit.insert("ducklake_table", ["table_id", "table_uuid", "begin_snapshot", "end_snapshot", "schema_id", "table_name", "path", "path_is_relative"], @source_state.tables.map { |record|
            [record.table_id, record.table_uuid, record.begin_snapshot, record.end_snapshot, record.schema_id, record.table_name, directory(record.path), true] of Value
          })
          orders = @source_state.columns.to_h { |record| { {record.table_id, record.column_id, record.begin_snapshot}, record.column_order.to_i64 } }
          columns = @tables.flat_map do |table_id, table|
            table.state.versions.map do |column|
              [column.column_id, column.begin_snapshot, column.end_snapshot, table_id, orders[{table_id, column.column_id, column.begin_snapshot}], column.name, column.type,
               column.initial_default, nil, column.nullable?, "literal"] of Value
            end
          end
          commit.insert("ducklake_column", ["column_id", "begin_snapshot", "end_snapshot", "table_id", "column_order", "column_name", "column_type", "initial_default", "default_value", "nulls_allowed", "default_value_type"], columns)
          altered = @tables.to_h do |table_id, table|
            ids = [table.record.begin_snapshot] + table.state.versions.map(&.begin_snapshot) + table.state.versions.compact_map(&.end_snapshot)
            {table_id, ids.uniq!.reject { |id| table.record.end_snapshot.try(&.<= id) }}
          end
          versions = schema_versions(altered.values.flatten.uniq!)
          altered = altered.flat_map { |table_id, ids| ids.map { |id| [id, versions[id], table_id] of Value } }
          commit.insert("ducklake_schema_versions", ["begin_snapshot", "schema_version", "table_id"], altered)
        end

        # Returns the schema version of each of the snapshots `ids`, which changed tables. Expired
        # snapshots took theirs along, but each change had a higher one than those before.
        private def schema_versions(ids : Array(Int64)) : Hash(Int64, Int64)
          versions = @source_state.snapshots.to_h { |record| {record.snapshot_id, record.schema_version} }
          oldest = @source_state.snapshots.min_of(&.snapshot_id)
          version = versions[oldest] - (ids.includes?(oldest) ? 1 : 0)
          ids.select(&.< oldest).sort!.reverse_each do |id|
            versions[id] = version
            version -= 1
          end
          versions
        end

        private def write_rows(commit : Commit, table : ImportedTable) : Nil
          next_row_id = 0_i64
          active = [] of ImportedFile
          table.files.sort_by! { |file| {file.record.begin_snapshot, file.id} }.each do |entry|
            DataFiles.insert(commit, table.state, entry.file, next_row_id, entry.record.begin_snapshot, id: entry.id, end_snapshot: entry.record.end_snapshot)
            next_row_id += entry.record.record_count
            active << entry unless entry.record.end_snapshot
            if deletes = entry.deletes
              DataFiles.insert_deletes(commit, table.state, deletes, entry.id, id: entry.deletes_id, end_snapshot: entry.record.end_snapshot)
            end
          end
          return if table.files.empty?
          commit.insert("ducklake_table_stats", {
            "table_id" => table.record.table_id, "record_count" => active.sum(0_i64, &.record.record_count),
            "next_row_id" => next_row_id, "file_size_bytes" => active.sum(0_i64, &.file.size),
          })
          TableStats.rebuild(commit, table.state)
        end

        # The JSON catalog does not record what a snapshot changed, but it follows from the rest.
        private def changes : Hash(Int64, Changes)
          result = Hash(Int64, Changes).new { |hash, id| hash[id] = Changes.new }
          schemas = @source_state.schemas.to_h { |record| {record.schema_id, record.schema_name} }
          @source_state.schemas.each do |record|
            result[record.begin_snapshot].add("created_schema", [record.schema_name])
            record.end_snapshot.try { |id| result[id].add("dropped_schema", record.schema_id) }
          end
          @tables.each do |table_id, table|
            first, last = table.record.begin_snapshot, table.record.end_snapshot
            result[first].add("created_table", [schemas[table.record.schema_id], table.record.table_name])
            last.try { |id| result[id].add("dropped_table", table_id) }
            alive = ->(id : Int64) { last.nil? || id < last }
            table.state.versions.each do |column|
              result[column.begin_snapshot].add("altered_table", table_id) if column.begin_snapshot > first
              column.end_snapshot.try { |id| result[id].add("altered_table", table_id) if alive.call(id) }
            end
            table.files.each do |file|
              result[file.record.begin_snapshot].add("inserted_into_table", table_id)
              file.record.end_snapshot.try { |id| result[id].add("deleted_from_table", table_id) if alive.call(id) }
            end
          end
          @source_state.delete_files.each { |record| result[record.begin_snapshot].add("deleted_from_table", record.table_id) }
          result
        end
      end

      class Catalog
        # Creates a catalog in `backend` with everything in the JSON catalog `source`: every
        # snapshot, table, schema change, data file and delete.
        #
        # Data files are not copied, so only one of the catalogs may be used for changes afterwards.
        # Stop writers of `source` first. Either everything is migrated or nothing is.
        #
        # `store_root` is what precedes the keys of the object store in paths for other clients, such
        # as `s3://bucket/`. By default it is the directory of a `LocalObjectStore`; other stores
        # need it unless only this library opens the lake with the same store.
        def self.import(source : DuckLake::Catalog, backend : Backend, store_root : String? = nil, data_inlining_row_limit : Int? = nil,
                        max_retries : Int32 = DEFAULT_RETRIES, pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : Catalog
          root = store_root || local_root(source.data_store) || ""
          storage = Storage.new(source.data_store, "#{root}#{source.data_prefix}", root)
          catalog = new(backend, storage, Layout::VERSION, false, data_inlining_row_limit.try(&.to_i64), max_retries)
          Importer.new(source, catalog, pool).run
          catalog
        end

        private def self.local_root(store : ::ObjectStore) : String?
          return unless store.is_a?(::ObjectStore::LocalObjectStore)
          root = ::File.expand_path(store.root)
          root.ends_with?('/') ? root : "#{root}/"
        end
      end
    end
  end
end
