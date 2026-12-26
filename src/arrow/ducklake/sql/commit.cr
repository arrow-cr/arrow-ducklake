module Arrow
  module DuckLake
    module SQL
      # A commit under construction, inside the write transaction of the catalog database.
      class Commit
        # Transaction to write with.
        getter conn : Connection
        getter catalog : Catalog
        # State before this commit.
        getter latest : SnapshotInfo
        # Identifier of the new snapshot.
        getter snapshot_id : Int64
        getter changes = Changes.new
        # What others did since the base of this commit.
        # :nodoc:
        property others = Changes.new
        # :nodoc:
        #
        # Whether the commit has several changes of definitions, which can undo each other.
        property? compound = false
        # :nodoc:
        #
        # Objects that the changes of definitions named, in order.
        getter seen = [] of Int64
        # :nodoc:
        #
        # Rows that the transaction added to tables before the current change of definitions.
        property pending = {} of Int64 => Int64
        getter schema_version : Int64

        @next_catalog_id : Int64
        @next_file_id : Int64

        # :nodoc:
        def initialize(@catalog, @conn, @latest)
          @snapshot_id = @latest.snapshot_id + 1
          @schema_version = @latest.schema_version
          @next_catalog_id = @latest.next_catalog_id
          @next_file_id = @latest.next_file_id
        end

        # Reserves an identifier for a schema, table, view, macro, partition or sort order.
        def catalog_id : Int64
          @next_catalog_id += 1
          @next_catalog_id - 1
        end

        # Reserves an identifier for a data file, delete file or name mapping.
        def file_id : Int64
          @next_file_id += 1
          @next_file_id - 1
        end

        @stats_changed = false

        # :nodoc:
        #
        # Notes that statistics of a whole table changed. DuckDB keeps those that it read until the
        # number of the next file changes.
        def stats_changed : Nil
          @stats_changed = true
        end

        # :nodoc:
        #
        # The new snapshot as far as it is known, for reading what this commit wrote.
        def current : SnapshotInfo
          SnapshotInfo.new(@snapshot_id, @latest.snapshot_time, @schema_version, @next_catalog_id, @next_file_id)
        end

        # :nodoc:
        #
        # Returns the definition of a table with the changes of this commit.
        def load(table_id : Int64) : TableState
          TableState.load(@conn, @catalog.storage, current, table_id) || raise ConflictError.new("DuckLake table #{table_id} was dropped")
        end

        # :nodoc:
        def seen(id : Int64) : Nil
          @seen << id
        end

        # :nodoc:
        #
        # Returns `true` if this commit created the object.
        def new?(id : Int64) : Bool
          id >= @latest.next_catalog_id
        end

        # :nodoc:
        #
        # Returns the number of rows that the table had before this commit.
        def rows(table_id : Int64) : Int64
          row = @conn.query_one?("SELECT record_count FROM ducklake_table_stats WHERE table_id = ?", [table_id] of Value)
          row ? SQL.int(row[0]) : 0_i64
        end

        # :nodoc:
        def rows?(table_id : Int64) : Bool
          rows(table_id) > 0 || (@pending[new?(table_id) ? @latest.next_catalog_id - table_id - 1 : table_id]? || 0) > 0
        end

        # Objects that were created or renamed, with the kind of the change and their name.
        @created = {} of Int64 => {String, Array(String)}

        # :nodoc:
        def created(kind : String, id : Int64, path : Array(String)) : Nil
          @created[id] = {kind, path}
        end

        # :nodoc:
        def altered(table_id : Int64) : Nil
          return if new?(table_id)
          @changes.add("altered_table", table_id)
          altered_tables << table_id
        end

        # :nodoc:
        #
        # Tables from before this commit that it alters, renames or drops.
        getter altered_tables = Set(Int64).new

        # :nodoc:
        def dropped(kind : String, id : Int64) : Nil
          @created.delete(id)
          @changes.remove(id)
          @changes.add(kind, id) unless new?(id)
        end

        # :nodoc:
        #
        # Completes the changes of definitions, after those of rows.
        def finish_definitions : Nil
          @created.each do |id, (kind, path)|
            @changes.add(kind, path)
            create_inlined(id) if kind == "created_table" && new?(id)
          end
          purge if @compound
        end

        # DuckDB expects the table for inlined rows from the beginning.
        private def create_inlined(table_id : Int64) : Nil
          return unless @conn.query("SELECT 1 FROM ducklake_inlined_data_tables WHERE table_id = ?", [table_id] of Value).empty?
          state = load(table_id)
          return unless @catalog.settings(@conn, state.info).inline_limit > 0 && Inlining.possible?(state.columns, @catalog)
          Inlining.create(self, table_id, state.columns, @schema_version)
        end

        private PURGED = %w(ducklake_schema ducklake_table ducklake_column ducklake_column_tag ducklake_tag ducklake_view ducklake_view_column_tag ducklake_partition_info ducklake_sort_info ducklake_macro)
        # Tables with parts of others, and the column with the identifier of the whole.
        private PARTS = {
          "ducklake_partition_info" => { {"ducklake_partition_column", "partition_id"} },
          "ducklake_sort_info"      => { {"ducklake_sort_expression", "sort_id"} },
          "ducklake_macro"          => { {"ducklake_macro_impl", "macro_id"}, {"ducklake_macro_parameters", "macro_id"} },
          "ducklake_table"          => { {"ducklake_schema_versions", "table_id"} },
        }

        # Deletes what was created and dropped, or changed again, by this commit.
        private def purge : Nil
          args = [@snapshot_id, @snapshot_id] of Value
          PURGED.each do |table|
            next if table == "ducklake_view_column_tag" && @catalog.version == "1.0"
            condition = "begin_snapshot = ? AND end_snapshot = ?"
            PARTS[table]?.try &.each do |part, key|
              @conn.query("SELECT #{key} FROM #{table} WHERE #{condition}", args).each do |row|
                next if @created.has_key?(SQL.int(row[0])) || (table == "ducklake_table" && !new?(SQL.int(row[0])))
                @conn.exec("DELETE FROM #{part} WHERE #{key} = ?", [row[0]] of Value)
              end
            end
            @conn.exec("DELETE FROM #{table} WHERE #{condition}", args)
          end
        end

        # Records that this commit changes the schema of the lake, and of table `table_id`.
        def schema_changed(table_id : Int64? = nil) : Nil
          @schema_version = @latest.schema_version + 1
          return unless table_id
          if @conn.query("SELECT 1 FROM ducklake_schema_versions WHERE table_id = ? AND schema_version = ?", [table_id, @schema_version] of Value).empty?
            insert("ducklake_schema_versions", {"begin_snapshot" => @snapshot_id, "schema_version" => @schema_version, "table_id" => table_id})
          end
        end

        # Inserts one row, leaving out columns that the version of the catalog does not have.
        def insert(table : String, values : Hash(String, _)) : Nil
          values = values.reject { |column, _| Layout::ADDED_IN_1_1.includes?({table, column}) } if @catalog.version == "1.0"
          @conn.insert(table, values.keys, [values.values.map(&.as(Value))])
        end

        # Inserts rows that have a value for each of `columns`.
        def insert(table : String, columns : Array(String), rows : Array(Row)) : Nil
          if @catalog.version == "1.0"
            keep = columns.each_index.reject { |i| Layout::ADDED_IN_1_1.includes?({table, columns[i]}) }.to_a
            if keep.size < columns.size
              rows = rows.map { |row| keep.map { |i| row[i] } }
              columns = keep.map { |i| columns[i] }
            end
          end
          @conn.insert(table, columns, rows)
        end

        # Ends the current rows of `table` with `key` equal to `id`.
        def finish(table : String, key : String, id : Int64) : Nil
          @conn.exec("UPDATE #{table} SET end_snapshot = ? WHERE #{key} = ? AND end_snapshot IS NULL", [@snapshot_id, id] of Value)
        end

        # :ditto:
        def finish(table : String, key : String, ids : Array(Int64)) : Nil
          SQL.each_list(ids) do |list, _|
            @conn.exec("UPDATE #{table} SET end_snapshot = ? WHERE #{key} IN (#{list}) AND end_snapshot IS NULL", [@snapshot_id] of Value)
          end
        end

        # Records files, by their identifiers and full paths, for deletion once it is safe.
        def schedule_deletion(files : Array({Int64, String})) : Nil
          now = SQL.time_text(Time.utc)
          rows = files.map do |id, path|
            relative, is_relative = @catalog.storage.relative(path)
            [id, relative, is_relative, now] of Value
          end
          insert("ducklake_files_scheduled_for_deletion", ["data_file_id", "path", "path_is_relative", "schedule_start"], rows)
        end

        # :nodoc:
        def close(author : String?, message : String?, extra_info : String?) : Nil
          file_id if @stats_changed && @next_file_id == @latest.next_file_id
          insert("ducklake_snapshot", {
            "snapshot_id"     => @snapshot_id,
            "snapshot_time"   => SQL.time_text(Math.max(Time.utc, @latest.snapshot_time)),
            "schema_version"  => @schema_version,
            "next_catalog_id" => @next_catalog_id,
            "next_file_id"    => @next_file_id,
          })
          insert("ducklake_snapshot_changes", {
            "snapshot_id"       => @snapshot_id,
            "changes_made"      => @changes.to_s,
            "author"            => author,
            "commit_message"    => message,
            "commit_extra_info" => extra_info,
          })
        end
      end
    end
  end
end
