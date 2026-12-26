module Arrow
  module DuckLake
    module SQL
      # Definition of a table at one snapshot.
      class TableState
        getter snapshot : SnapshotInfo
        getter info : TableInfo
        # Columns at the snapshot, in order.
        getter columns : Array(ColumnInfo)
        # Every known version of every top-level column, also later ones, since files with old rows
        # can be newer than the snapshot. Versions that only expired snapshots had are missing.
        getter versions : Array(ColumnInfo)
        getter partition : PartitionSpec?
        getter sort_keys : Array(SortKey)

        # Whether the definition is still that of `CREATE TABLE`.
        getter? pristine : Bool

        # Every known version of every column, also of those inside of others, whose `children` are not set.
        getter history : Array(ColumnInfo)

        def initialize(@snapshot, @info, @columns, @versions, @partition, @sort_keys, @pristine = false, history : Array(ColumnInfo)? = nil)
          @history = history || @versions
        end

        # Returns the Arrow schema. Raises `Arrow::UnsupportedError` if a column has no Arrow type.
        def schema : Arrow::Schema
          @schema ||= Arrow::Schema.new(@columns.map(&.arrow_field))
        end

        @schema : Arrow::Schema?

        # Returns the column named `name`, preferring an exact match over one with other case.
        def column?(name : String) : ColumnInfo?
          @columns.find { |column| column.name == name } || @columns.find { |column| column.name.compare(name, case_insensitive: true) == 0 }
        end

        # :ditto:
        def column(name : String) : ColumnInfo
          column?(name) || raise NotFoundError.new("Column #{name.inspect} not found in DuckLake table #{@info.name.inspect}")
        end

        # Returns the column named `name`, or the field that a name with dots leads to: `address.city`,
        # `tags.element` for the elements of a list, `limits.value` for the values of a map.
        # Parts with a dot in them are in double quotes.
        def find(name : String) : ColumnInfo
          if found = column?(name)
            return found
          end
          columns = @columns
          found = nil
          Path.split(name).each do |part|
            found = columns.find { |column| column.name == part } || columns.find { |column| column.name.compare(part, case_insensitive: true) == 0 } ||
                    raise NotFoundError.new("Column #{name.inspect} not found in DuckLake table #{@info.name.inspect}")
            columns = found.children
          end
          found.not_nil!
        end

        # Returns the column with the identifier `id`, also inside of another one.
        def column_with_id?(id : Int64) : ColumnInfo?
          @by_id ||= @columns.flat_map(&.tree).to_h { |column| {column.column_id, column} }
          @by_id.not_nil![id]?
        end

        @by_id : Hash(Int64, ColumnInfo)?

        # :nodoc:
        #
        # Computes what is computed only once, before other threads get this definition.
        def prepare : Nil
          column_with_id?(0_i64)
          schema
        rescue Arrow::UnsupportedError
          # This is for whoever asks for the schema.
        end

        # Returns the columns that the table had at an earlier snapshot.
        def columns_at(snapshot_id : Int64) : Array(ColumnInfo)
          TableState.tree(@history, snapshot_id)
        end

        # :nodoc:
        #
        # Returns this definition for reading the files of `snapshot`.
        def with_snapshot(snapshot : SnapshotInfo) : TableState
          TableState.new(snapshot, @info, @columns, @versions, @partition, @sort_keys, @pristine, @history)
        end

        # :nodoc:
        #
        # Returns this definition with other columns, and without partition keys unless `partition`.
        def with_columns(columns : Array(ColumnInfo), partition : PartitionSpec? = nil) : TableState
          TableState.new(@snapshot, @info, columns, @versions, partition, @sort_keys, @pristine, @history)
        end

        # Returns the columns of the partition keys.
        def partition_columns : Array(ColumnInfo)
          (@partition.try(&.fields) || [] of PartitionField).map do |field|
            @columns.find { |column| column.column_id == field.column_id } || raise DuckLakeError.new("Corrupt DuckLake catalog: partition column #{field.column_id} does not exist")
          end
        end

        # :nodoc:
        def self.load(conn : Connection, storage : Storage, snapshot : SnapshotInfo, table_id : Int64) : TableState?
          id = snapshot.snapshot_id
          row = conn.query_one?(<<-SQL, [table_id, id, id] of Value)
            SELECT t.table_id, t.schema_id, t.table_name, t.table_uuid, t.path, t.path_is_relative, t.begin_snapshot, s.path, s.path_is_relative
            FROM ducklake_table t JOIN ducklake_schema s ON s.schema_id = t.schema_id
            WHERE t.table_id = ? AND t.begin_snapshot <= ? AND (t.end_snapshot IS NULL OR t.end_snapshot > ?)
            SQL
          return unless row
          info = table_info(row, storage)
          history = columns(conn, table_id)
          partition, sort_keys, pristine = layout(conn, table_id, id)
          new(snapshot, info, tree(history, id), history.select(&.parent_column.nil?), partition, sort_keys, pristine, history)
        end

        # :nodoc:
        def self.table_info(row : Row, storage : Storage) : TableInfo
          schema_path = storage.resolve(SQL.str?(row[7]) || "", SQL.bool(row[8], true))
          path = storage.resolve(SQL.str?(row[4]) || "", SQL.bool(row[5], true), schema_path)
          TableInfo.new(SQL.int(row[0]), SQL.int(row[1]), SQL.str(row[2]), SQL.str(row[3]), path, SQL.int(row[6]))
        end

        # Most levels of nested types in a column.
        private MAX_DEPTH = 64

        # :nodoc:
        #
        # Returns the columns that `history` has at a snapshot, with their fields.
        def self.tree(history : Array(ColumnInfo), snapshot_id : Int64) : Array(ColumnInfo)
          visible = history.select(&.visible_at?(snapshot_id))
          return visible if visible.none?(&.parent_column)
          tree(visible.group_by(&.parent_column), nil, 0)
        end

        private def self.tree(rows : Hash(Int64?, Array(ColumnInfo)), parent : Int64?, depth : Int32) : Array(ColumnInfo)
          raise DuckLakeError.new("Corrupt DuckLake catalog: a column has more than #{MAX_DEPTH} levels") if depth > MAX_DEPTH
          (rows[parent]? || [] of ColumnInfo).map do |column|
            next column unless column.nested?
            children = tree(rows, column.column_id, depth + 1)
            expected = {"list" => 1, "map" => 2}[column.type]?
            unless expected ? children.size == expected : children.size > 0
              raise DuckLakeError.new("Corrupt DuckLake catalog: column #{column.name.inspect} of type #{column.type} has #{children.size} fields")
            end
            column.copy_with(children: children)
          end
        end

        # :nodoc:
        def self.columns(conn : Connection, table_id : Int64) : Array(ColumnInfo)
          conn.query(<<-SQL, [table_id] of Value).map { |row| column(row) }
            SELECT column_id, begin_snapshot, end_snapshot, column_name, column_type, initial_default, default_value, nulls_allowed,
              parent_column, default_value_type, default_value_dialect
            FROM ducklake_column WHERE table_id = ?
            ORDER BY column_order, begin_snapshot
            SQL
        end

        private def self.column(row : Row) : ColumnInfo
          ColumnInfo.new(SQL.int(row[0]), SQL.int(row[1]), SQL.int?(row[2]), SQL.str(row[3]), SQL.str(row[4]).downcase, SQL.str?(row[5]), SQL.str?(row[6]),
            SQL.bool(row[7], true), SQL.int?(row[8]), SQL.str?(row[9]).presence || "literal", SQL.str?(row[10]))
        end

        # Returns the partition and sort keys, and whether the table never changed. One query for all
        # saves waiting for the database.
        private def self.layout(conn : Connection, table_id : Int64, snapshot_id : Int64) : {PartitionSpec?, Array(SortKey), Bool}
          visible = "i.table_id = ? AND i.begin_snapshot <= ? AND (i.end_snapshot IS NULL OR i.end_snapshot > ?)"
          args = [table_id, snapshot_id, snapshot_id] of Value
          rows = conn.query(<<-SQL, args + args + [table_id] of Value)
            SELECT 1 AS kind, i.partition_id AS id, c.partition_key_index AS position, c.column_id, c.transform, NULL AS sort_direction, NULL AS null_order, NULL AS dialect
            FROM ducklake_partition_info i JOIN ducklake_partition_column c ON c.partition_id = i.partition_id AND c.table_id = i.table_id
            WHERE #{visible}
            UNION ALL
            SELECT 2, i.sort_id, e.sort_key_index, NULL, e.expression, e.sort_direction, e.null_order, e.dialect
            FROM ducklake_sort_info i JOIN ducklake_sort_expression e ON e.sort_id = i.sort_id AND e.table_id = i.table_id
            WHERE #{visible}
            UNION ALL
            SELECT 3, COUNT(*), NULL, NULL, NULL, NULL, NULL, NULL FROM ducklake_schema_versions WHERE table_id = ?
            ORDER BY 1, 2, 3
            SQL
          partition = rows.select(&.[0].== 1)
          spec = PartitionSpec.new(SQL.int(partition[0][1]), partition.map { |row| PartitionField.new(SQL.int(row[3]), SQL.str(row[4])) }) unless partition.empty?
          sort_keys = rows.select(&.[0].== 2).map do |row|
            SortKey.new(SQL.str(row[4]), SQL.str?(row[5]) == "DESC", SQL.str?(row[6]) == "NULLS_FIRST", SQL.str?(row[7]) || "duckdb")
          end
          {spec, sort_keys, SQL.int(rows[-1][1]) == 1}
        end
      end

      # An inlined data table: rows of a table that the catalog database holds itself.
      class InlinedTable
        # Name of the table in the catalog database.
        getter name : String
        getter schema_version : Int64
        # Columns of the table when its rows were written.
        getter columns : Array(ColumnInfo)

        def initialize(@name, @schema_version, @columns)
        end
      end

      # Rows of an inlined data table that are visible at a snapshot.
      class InlinedRows
        getter table : InlinedTable
        # Columns that were read, a subset of those of the table.
        getter columns : Array(ColumnInfo)
        # Row id, first snapshot, end snapshot, and the values of `columns`.
        getter rows : Array(Row)

        def initialize(@table, @columns, @rows)
        end
      end

      # The files and inlined rows of a table at one snapshot.
      class FileSet
        def files : Array(DataFileInfo)
          @index.files
        end

        # :nodoc:
        getter index : FileIndex
        # Delete file of a data file, by the identifier of the data file.
        getter delete_files : Hash(Int64, DeleteFileInfo)
        # Positions deleted without a delete file, by the identifier of the data file.
        getter inlined_deletes : Hash(Int64, Array(Int64))
        getter inlined : Array(InlinedRows)
        # The snapshot, and whether it is the last one.
        getter snapshot_id : Int64
        getter? latest : Bool

        def initialize(@index, @delete_files, @inlined_deletes, @inlined, @snapshot_id, @latest)
        end

        # Returns `true` if a delete file can have deletes that came after the snapshot, so that
        # its rows must be checked. DuckDB leaves out the `partial_max` of some files.
        def later_deletes?(delete_file : DeleteFileInfo, catalog : Catalog) : Bool
          return false if @latest
          last = delete_file.partial_max
          last ? last > @snapshot_id : FileReader.dated?(catalog, delete_file)
        end

        # Returns the number of rows at the snapshot. At an old snapshot
        # it can be wrong for files that rows of several snapshots were moved to, see `Table#row_count`.
        def row_count : Int64
          files.sum(0_i64) { |file| row_count(file) } + @inlined.sum(0_i64, &.rows.size)
        end

        # Returns the number of rows of `file` that are not deleted.
        def row_count(file : DataFileInfo) : Int64
          file.record_count - (@delete_files[file.data_file_id]?.try(&.delete_count) || 0_i64) - (@inlined_deletes[file.data_file_id]?.try(&.size) || 0)
        end

        # Returns `true` if `#row_count` is right for `file` at the last snapshot. Older versions of
        # DuckDB could delete a row in a delete file and again in the catalog database.
        def counted?(file : DataFileInfo) : Bool
          !(@delete_files.has_key?(file.data_file_id) && @inlined_deletes.has_key?(file.data_file_id))
        end

        # :nodoc:
        #
        # Files without rows that match `predicates` can be missing.
        def self.load(conn : Connection, catalog : Catalog, state : TableState, columns : Enumerable(ColumnInfo)? = nil, inlined : Bool = true, latest : Bool? = nil, predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate) : FileSet
          table_id, id = state.info.table_id, state.snapshot.snapshot_id
          latest = conn.query("SELECT 1 FROM ducklake_snapshot WHERE snapshot_id > ? LIMIT 1", [id] of Value).empty? if latest.nil?
          index = catalog.file_cache.fetch(conn, catalog.storage, state, latest, predicates)
          deletes = index.deletes { read_deletes(conn, catalog, state) }
          rows = [] of InlinedRows
          if inlined && deletes.inlined_tables
            rows = catalog.inlined_tables(conn, table_id, state.history).map { |table| catalog.read_inlined(conn, table, id, columns.try(&.map(&.column_id).to_set)) }
          end
          new(index, deletes.files, deletes.inlined, rows, id, latest)
        end

        private def self.read_deletes(conn : Connection, catalog : Catalog, state : TableState) : FileIndex::Deletes
          table_id, id = state.info.table_id, state.snapshot.snapshot_id
          files = {} of Int64 => DeleteFileInfo
          conn.each("SELECT #{DELETE_FILE_COLUMNS} FROM ducklake_delete_file WHERE table_id = ? AND begin_snapshot <= ? AND (end_snapshot IS NULL OR end_snapshot > ?)", [table_id, id, id], DELETE_FILE_KINDS) do |row|
            file = delete_file(row, catalog.storage, state.info.path)
            files[file.data_file_id] = file
          end
          inlined_tables = conn.query("SELECT 1 FROM ducklake_inlined_data_tables WHERE table_id = ? LIMIT 1", [table_id] of Value).size > 0
          FileIndex::Deletes.new(files, inlined_deletes(conn, table_id, id), inlined_tables)
        end

        # :nodoc:
        def self.inlined_deletes(conn : Connection, table_id : Int64, snapshot_id : Int64) : Hash(Int64, Array(Int64))
          result = {} of Int64 => Array(Int64)
          name = "ducklake_inlined_delete_#{table_id}"
          return result unless conn.table_exists?(name)
          conn.query("SELECT file_id, row_id FROM #{name} WHERE begin_snapshot <= ? ORDER BY file_id, row_id", [snapshot_id] of Value).each do |row|
            (result[SQL.int(row[0])] ||= [] of Int64) << SQL.int(row[1])
          end
          result
        end

        # :nodoc:
        DATA_FILE_COLUMNS = "data_file_id, begin_snapshot, end_snapshot, path, path_is_relative, record_count, file_size_bytes, footer_size, row_id_start, partition_id, mapping_id, partial_max, encryption_key, file_format"
        # :nodoc:
        DATA_FILE_KINDS = "iiisbiiiiiiiss"
        # :nodoc:
        DELETE_FILE_COLUMNS = "delete_file_id, data_file_id, begin_snapshot, end_snapshot, path, path_is_relative, format, delete_count, file_size_bytes, partial_max, encryption_key"
        # :nodoc:
        DELETE_FILE_KINDS = "iiiisbsiiis"

        # :nodoc:
        def self.data_file(row : Row, storage : Storage, base : String, first : Int32 = 0) : DataFileInfo
          format = SQL.str?(row[first + 13])
          raise Arrow::UnsupportedError.new("DuckLake data files in format #{format.inspect} are not supported") unless format.nil? || format == "parquet"
          path = storage.file(SQL.str(row[first + 3]), SQL.bool(row[first + 4]), base)
          DataFileInfo.new(SQL.int(row[first]), SQL.int(row[first + 1]), SQL.int?(row[first + 2]), path, SQL.size(row[first + 5]),
            SQL.size(row[first + 6]), SQL.size?(row[first + 7]), SQL.size?(row[first + 8]), SQL.int?(row[first + 9]), SQL.int?(row[first + 10]), SQL.int?(row[first + 11]), storage.encryption_key(path, SQL.str?(row[first + 12])))
        end

        # :nodoc:
        def self.delete_file(row : Row, storage : Storage, base : String) : DeleteFileInfo
          path = storage.file(SQL.str(row[4]), SQL.bool(row[5]), base)
          DeleteFileInfo.new(SQL.int(row[0]), SQL.int(row[1]), SQL.int(row[2]), SQL.int?(row[3]), path,
            SQL.str?(row[6]) || "parquet", SQL.size(row[7]), SQL.size(row[8]), SQL.int?(row[9]), storage.encryption_key(path, SQL.str?(row[10])))
        end
      end
    end
  end
end
