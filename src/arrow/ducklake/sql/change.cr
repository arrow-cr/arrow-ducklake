module Arrow
  module DuckLake
    module SQL
      # :nodoc:
      #
      # Statistics of whole tables, which DuckDB answers `MIN` and `MAX` from.
      module TableStats
        extend self

        # Adds `rows` rows with statistics `stats`, and returns the first of `new_ids` new row ids.
        def add(commit : Commit, state : TableState, rows : Int64, new_ids : Int64, bytes : Int64, stats : Array(FileStats)) : Int64
          commit.stats_changed
          conn, table_id = commit.conn, state.info.table_id
          row = conn.query_one?("SELECT record_count, next_row_id FROM ducklake_table_stats WHERE table_id = ?", [table_id] of Value)
          unless row
            commit.insert("ducklake_table_stats", {"table_id" => table_id, "record_count" => rows, "next_row_id" => new_ids, "file_size_bytes" => bytes})
            insert_columns(commit, table_id, stats)
            return 0_i64
          end
          before, first = SQL.int(row[0]), SQL.int(row[1])
          conn.exec("UPDATE ducklake_table_stats SET record_count = record_count + ?, next_row_id = next_row_id + ?, file_size_bytes = file_size_bytes + ? WHERE table_id = ?",
            [rows, new_ids, bytes, table_id] of Value)
          current = conn.query("SELECT column_id, contains_null, contains_nan, min_value, max_value, extra_stats FROM ducklake_table_column_stats WHERE table_id = ?", [table_id] of Value)
          if current.empty? && before == 0
            insert_columns(commit, table_id, stats)
          else
            known = current.to_h { |entry| {SQL.int(entry[0]), entry} }
            stats.each { |entry| known[entry.column_id]?.try { |old| merge(commit, state, before, entry, old) } }
          end
          first
        end

        private def insert_columns(commit : Commit, table_id : Int64, stats : Array(FileStats)) : Nil
          rows = stats.map do |entry|
            exact = entry.min ? true : nil
            [table_id, entry.column_id, entry.null_count.try(&.> 0), entry.contains_nan, entry.min, entry.max, exact, exact, entry.extra] of Value
          end
          commit.insert("ducklake_table_column_stats", ["table_id", "column_id", "contains_null", "contains_nan", "min_value", "max_value", "min_is_exact", "max_is_exact", "extra_stats"], rows)
        end

        private def merge(commit : Commit, state : TableState, before : Int64, entry : FileStats, old : Row) : Nil
          nulls = old[1].nil? && before > 0 ? (entry.null_count.try(&.> 0) ? true : nil) : SQL.bool(old[1]) || (entry.null_count || 1_i64) > 0
          nans = old[2].nil? && (before > 0 || entry.contains_nan.nil?) ? nil : SQL.bool(old[2]) || entry.contains_nan != false
          min, max = SQL.str?(old[3]), SQL.str?(old[4])
          if entry.value_count != 0
            if min && max && (new_min = entry.min) && (new_max = entry.max)
              column = state.column_with_id?(entry.column_id).not_nil!
              min, max = Stats.merge(min, new_min, column, -1), Stats.merge(max, new_max, column, 1)
            elsif before == 0
              min, max = entry.min, entry.max
            else
              min = max = nil
            end
          end
          min = max = nil unless min && max
          # Files of other clients can have more to say about Variants than those written here.
          extra = before == 0 ? entry.extra : (entry.extra ? GeometryStats.merge(SQL.str?(old[5]), entry.extra) : nil)
          commit.conn.exec("UPDATE ducklake_table_column_stats SET extra_stats = ? WHERE table_id = ? AND column_id = ?", [extra, state.info.table_id, entry.column_id] of Value) unless extra == old[5]
          return if nulls == old[1].try { |value| SQL.bool(value) } && nans == old[2].try { |value| SQL.bool(value) } && min == old[3] && max == old[4]
          exact = min ? true : nil
          flags = commit.catalog.version == "1.0" ? "" : ", min_is_exact = ?, max_is_exact = ?"
          args = [nulls, nans, min, max] of Value
          args << exact << exact unless flags.empty?
          args << state.info.table_id << entry.column_id
          commit.conn.exec("UPDATE ducklake_table_column_stats SET contains_null = ?, contains_nan = ?, min_value = ?, max_value = ?#{flags} WHERE table_id = ? AND column_id = ?", args)
        end

        # Combines the statistics of several files.
        def merged(files : Array(Array(FileStats)), columns : Array(ColumnInfo)) : Array(FileStats)
          return files[0] if files.size == 1
          known_columns = columns.flat_map(&.leaves).to_h { |column| {column.column_id, column} }
          files.flatten.group_by(&.column_id).compact_map do |id, stats|
            column = known_columns[id]? || next
            with_values = stats.reject(&.value_count.== 0)
            known = with_values.all?(&.min)
            min = known ? with_values.compact_map(&.min).reduce? { |a, b| Stats.merge(a, b, column, -1) || a } : nil
            max = known ? with_values.compact_map(&.max).reduce? { |a, b| Stats.merge(a, b, column, 1) || a } : nil
            FileStats.new(id, stats.sum(0_i64) { |s| s.value_count || 0_i64 }, stats.sum(0_i64) { |s| s.null_count || 0_i64 }, min, max, column.arrow_type.float? ? any_nan(stats) : nil,
              extra: stats.size == 1 ? stats[0].extra : stats.map(&.extra).reduce { |a, b| GeometryStats.merge(a, b) })
          end
        end

        private def any_nan(stats : Array(FileStats)) : Bool?
          return true if stats.any?(&.contains_nan)
          stats.any? { |entry| entry.contains_nan.nil? && entry.value_count != 0 } ? nil : false
        end

        # Collects the statistics of the columns again after files were rewritten.
        def rebuild(commit : Commit, state : TableState) : Nil
          commit.stats_changed
          conn, table_id = commit.conn, state.info.table_id
          conn.exec("DELETE FROM ducklake_table_column_stats WHERE table_id = ?", [table_id] of Value)
          files = conn.query("SELECT data_file_id FROM ducklake_data_file WHERE table_id = ? AND end_snapshot IS NULL", [table_id] of Value).map { |row| SQL.int(row[0]) }.to_set
          entries = conn.query("SELECT data_file_id, column_id, value_count, null_count, min_value, max_value, contains_nan, extra_stats FROM ducklake_file_column_stats WHERE table_id = ?", [table_id] of Value)
            .select { |row| files.includes?(SQL.int(row[0])) }
            .map { |row| FileStats.new(SQL.int(row[1]), SQL.int?(row[2]), SQL.int?(row[3]), SQL.str?(row[4]), SQL.str?(row[5]), row[6].try { |value| SQL.bool(value) }, extra: SQL.str?(row[7])) }
          parts = entries.group_by(&.column_id)
          # Rows in the catalog database have no statistics; only their absence is known.
          inlined = commit.catalog.inlined_tables(conn, table_id).any? { |table| !commit.catalog.read_inlined(conn, table, commit.snapshot_id, Set(Int64).new).rows.empty? }
          return if inlined || files.empty?
          known = state.columns.select(&.supported?).flat_map(&.leaves).select { |column| parts[column.column_id]?.try(&.size) == files.size }
          insert_columns(commit, table_id, known.flat_map { |column| merged(parts[column.column_id].map { |entry| [entry] }, [column]) })
        end

        # Counts again after files left the table. The bounds could belong to their rows.
        def remove(commit : Commit, table_id : Int64) : Nil
          commit.conn.exec("DELETE FROM ducklake_table_column_stats WHERE table_id = ?", [table_id] of Value)
          recount(commit, table_id)
        end

        # Counts the rows and bytes that the table has now. Differences would not do: DuckDB does not
        # count the rows that it flushes into files after the table was emptied.
        #
        # Rows of files count although they are deleted, and so do those in the database: a flush
        # writes them all to files, and DuckDB refuses to drop files with more rows than counted.
        def recount(commit : Commit, table_id : Int64) : Nil
          commit.stats_changed
          conn = commit.conn
          row = conn.query("SELECT CAST(COALESCE(SUM(record_count), 0) AS BIGINT), CAST(COALESCE(SUM(file_size_bytes), 0) AS BIGINT) FROM ducklake_data_file WHERE table_id = ? AND end_snapshot IS NULL", [table_id] of Value)[0]
          rows = SQL.int(row[0])
          conn.query("SELECT table_name FROM ducklake_inlined_data_tables WHERE table_id = ?", [table_id] of Value).each do |table|
            rows += SQL.int(conn.query("SELECT COUNT(*) FROM #{SQL.quote(SQL.str(table[0]))}")[0][0])
          end
          conn.exec("UPDATE ducklake_table_stats SET record_count = ?, file_size_bytes = ? WHERE table_id = ?", [rows, SQL.int(row[1]), table_id] of Value)
        end
      end

      # :nodoc:
      #
      # Prepared changes to the rows of one table: files are written, but not part of the lake.
      class TableChange
        property state : TableState
        getter claims = Claims.new

        # All deletes of a data file with the snapshot of each, the file `written` with them, and
        # the one that it replaces.
        class Deletes
          getter file : DataFileInfo
          getter positions : Array(Int64)
          getter snapshots : Array(Int64)
          getter replaced : DeleteFileInfo?
          property written : NewDeletes

          def initialize(@file, @positions, @snapshots, @replaced, @written)
          end
        end

        # Positions that this change deletes in a data file. Its delete file `previous` has the
        # positions `known`, with the snapshot that deleted each if it tells, and the catalog
        # database has `inlined`.
        class Marks
          getter file : DataFileInfo
          getter positions = [] of Int64
          getter previous : DeleteFileInfo?
          getter known : Array({Int64, Int64?})
          getter inlined : Array(Int64)

          def initialize(@file, @previous, @known, @inlined)
          end

          # All positions that are deleted, in order.
          def dead : Array(Int64)
            (@known.map(&.[0]) + @inlined + @positions).sort!
          end
        end

        # New files.
        getter files = [] of NewFile
        # New rows for the catalog database.
        getter inlined = [] of RowSet
        # New delete files, which replace those that the data files had.
        getter deletes = [] of Deletes
        # Files without any remaining rows.
        getter dropped = [] of DataFileInfo
        # Deleted positions for the catalog database, by data file.
        getter inlined_deletes = {} of Int64 => Array(Int64)
        # Deleted rows of the catalog database, by inlined data table.
        getter inlined_row_deletes = {} of String => Array(Int64)
        # Number of rows inserted, updated and deleted.
        property inserted = 0_i64
        property updated = 0_i64
        property deleted = 0_i64
        # Deletes that no file was written for yet, by data file.
        getter marks = {} of Int64 => Marks

        def initialize(@catalog : Catalog, @state, @settings : Settings, @writer : FileWriter, @pool : Arrow::MemoryPool)
        end

        getter settings : Settings
        getter writer : FileWriter

        # Number of rows that this change adds.
        def added_rows : Int64
          @files.sum(0_i64, &.record_count) + @inlined.sum(0_i64, &.rows)
        end

        # Returns `true` if `state` defines the same columns and partition keys as this change relies on.
        def fits?(state : TableState) : Bool
          @state.columns.size == state.columns.size && @state.columns.zip(state.columns).all? { |a, b| a.same_shape?(b) && a.arrow_field == b.arrow_field } &&
            @state.partition.try(&.fields) == state.partition.try(&.fields) && @state.info.path == state.info.path
        end

        def empty? : Bool
          @marks.empty? && @files.empty? && @inlined.empty? && @deletes.empty? && @dropped.empty? && @inlined_deletes.empty? && @inlined_row_deletes.empty?
        end

        # Adds rows, inline if there are few. Takes over `rows`.
        def insert(rows : RowSet) : Nil
          count = rows.rows
          if count == 0
            rows.release
          elsif count <= @settings.inline_limit && @inlined.sum(&.rows) + count <= @settings.inline_limit && inlinable?(rows)
            @inlined << rows
          else
            begin
              @files.concat(@writer.write(rows))
            ensure
              rows.release
            end
          end
        end

        private def inlinable?(rows : RowSet) : Bool
          Inlining.possible?(@state.columns, @catalog) && Inlining.storable?(rows, @state.columns, @catalog)
        end

        # Continues with another definition of the table. New rows get the columns it has.
        def redefine(state : TableState, settings : Settings, writer : FileWriter) : Nil
          before, @state, @settings, @writer = @state, state, settings, writer
          # partitions that this transaction made and replaced are not stored
          @files.map! do |file|
            partition = file.partition
            next file unless partition && partition[0] >= state.snapshot.next_catalog_id && partition[0] != state.partition.try(&.partition_id)
            file.with_partition(nil)
          end
          return if before.columns == state.columns
          @files.map!(&.redefined(before.columns, state.columns))
          sets = @inlined.dup
          @inlined.clear
          begin
            while rows = sets.first?
              changed = redefined(rows, before)
              sets.shift.release
              if inlinable?(changed)
                @inlined << changed
              else
                begin
                  @files.concat(@writer.write(changed))
                ensure
                  changed.release
                end
              end
            end
          ensure
            sets.each(&.release)
          end
        end

        private def redefined(rows : RowSet, before : TableState) : RowSet
          batches = [] of Arrow::RecordBatch
          begin
            rows.batches.each do |batch|
              columns = [] of Arrow::ColumnArray
              begin
                @state.columns.each do |column|
                  if index = before.columns.index { |old| old.column_id == column.column_id }
                    columns << Reshape.array(batch[index], Reshape.by_id(before.columns[index], column), column, @pool)
                  else
                    columns << SQL.constant(Reshape.initial(column), column.arrow_type, batch.physical_row_count, @pool)
                  end
                end
                batches << Arrow::RecordBatch.new(@state.schema, columns, batch.physical_row_count)
              rescue ex
                columns.each(&.release)
                raise ex
              end
            end
            RowSet.new(batches, rows.row_ids, rows.snapshots)
          rescue ex
            batches.each(&.release)
            raise ex
          end
        end

        # Replaces the identifiers of objects that this transaction creates, from `first` on.
        def renumber(first : Int64, by : Int64) : Nil
          return if by == 0
          @files.map! do |file|
            partition = file.partition
            partition && partition[0] >= first ? file.with_partition({partition[0] + by, partition[1]}) : file
          end
        end

        # Deletes `positions` of the file of `marks`.
        def delete(marks : Marks, positions : Array(Int64)) : Nil
          return if positions.empty?
          @claims.file(@state.info.table_id, marks.file.data_file_id)
          @deleted += positions.size
          marks.positions.concat(positions)
          @marks[marks.file.data_file_id] = marks
        end

        # Writes the delete files, once all changes were made.
        def finish : Nil
          @marks.each_value { |marks| write_deletes(marks) }
          @marks.clear
        end

        private def write_deletes(marks : Marks) : Nil
          file, positions, previous = marks.file, marks.positions, marks.previous
          if positions.size + marks.known.size + marks.inlined.size == file.record_count
            @dropped << file
          elsif positions.size <= @settings.inline_limit
            @inlined_deletes[file.data_file_id] = positions
          else
            expected = expected_snapshot_id
            all = positions.map { |position| {position, expected} }
            previous.try { |entry| marks.known.each { |position, snapshot| all << {position, snapshot || entry.begin_snapshot} } }
            all.sort!
            sorted, snapshots = all.map(&.[0]), all.map(&.[1])
            @deletes << Deletes.new(file, sorted, snapshots, previous, @writer.write_deletes(file, sorted, previous ? snapshots : nil))
          end
        end

        private def expected_snapshot_id : Int64
          @state.snapshot.snapshot_id + 1
        end

        # Removes a file that has `rows` rows left.
        def drop(file : DataFileInfo, rows : Int64) : Nil
          @claims.file(@state.info.table_id, file.data_file_id)
          @deleted += rows - (@marks.delete(file.data_file_id).try(&.positions.size) || 0)
          @dropped << file
        end

        # Returns `true` if this change removes the file.
        def dropped?(file : DataFileInfo) : Bool
          @dropped.any? { |other| other.data_file_id == file.data_file_id }
        end

        # Replaces rows that this change added to the catalog database, after deleting `deleted` of them.
        def replace(rows : RowSet, remaining : RowSet?, deleted : Int64) : Nil
          @deleted += deleted
          index = @inlined.index!(&.same?(rows))
          remaining ? (@inlined[index] = remaining) : @inlined.delete_at(index)
          rows.release
        end

        # Replaces a file that this change added, after deleting `deleted` rows of it.
        def replace(file : NewFile, remaining : Array(NewFile), deleted : Int64) : Nil
          @deleted += deleted
          index = @files.index!(&.same?(file))
          @files.delete_at(index)
          @files.concat(remaining)
          # Others wrote the files that have a mapping.
          @writer.discard(file.path) unless file.mapping
        end

        # Deletes rows of an inlined data table.
        def delete_inlined(table : InlinedTable, row_ids : Array(Int64)) : Nil
          return if row_ids.empty?
          @claims.delete_inlined(@state.info.table_id)
          @deleted += row_ids.size
          (@inlined_row_deletes[table.name] ||= [] of Int64).concat(row_ids)
        end

        def apply(commit : Commit) : Nil
          apply_deletes(commit)
          apply_inserts(commit)
        end

        def apply_deletes(commit : Commit) : Nil
          conn, table_id, id = commit.conn, @state.info.table_id, commit.snapshot_id
          commit.changes.add("deleted_from_table", table_id) unless @dropped.empty? && @deletes.empty?
          commit.changes.add("inlined_delete", table_id) unless @inlined_deletes.empty? && @inlined_row_deletes.empty?
          DataFiles.finish(commit, @dropped)
          @deletes.each { |deletes| date(deletes, id) if deletes.replaced }
          DataFiles.remove_deletes(commit, @deletes.compact_map(&.replaced))
          @deletes.each do |deletes|
            DataFiles.insert_deletes(commit, @state, deletes.written, deletes.file.data_file_id)
          end
          unless @inlined_deletes.empty?
            deletes = "ducklake_inlined_delete_#{table_id}"
            conn.exec("CREATE TABLE #{deletes} (file_id BIGINT, row_id BIGINT, begin_snapshot BIGINT)") unless conn.table_exists?(deletes)
            rows = @inlined_deletes.flat_map { |file_id, positions| positions.map { |position| [file_id, position, id] of Value } }
            conn.insert(deletes, ["file_id", "row_id", "begin_snapshot"], rows)
          end
          row_id, first, last = commit.catalog.inlined_columns
          @inlined_row_deletes.each do |name, ids|
            SQL.each_list(ids) do |list, count|
              changed = conn.exec("UPDATE #{SQL.quote(name)} SET #{last} = ? WHERE #{row_id} IN (#{list}) AND #{last} IS NULL AND #{first} <> ?", [id, id] of Value)
              raise ConflictError.new("Conflict: another commit deleted an inlined row of DuckLake table #{table_id}") unless changed == count
            end
          end
          TableStats.remove(commit, table_id) unless @dropped.empty?
        end

        # The file has the number of this commit, so it changes if others committed before.
        private def date(deletes : Deletes, snapshot_id : Int64) : Nil
          expected = deletes.written.last_snapshot
          return if expected == snapshot_id
          deletes.snapshots.map! { |snapshot| snapshot == expected ? snapshot_id : snapshot }
          @writer.discard(deletes.written.path)
          deletes.written = @writer.write_deletes(deletes.file, deletes.positions, deletes.snapshots)
        end

        def apply_inserts(commit : Commit) : Nil
          table_id = @state.info.table_id
          unless @files.empty?
            commit.changes.add("inserted_into_table", table_id)
            rows = @files.sum(0_i64, &.record_count)
            first = TableStats.add(commit, @state, rows, rows, @files.sum(0_i64, &.size), merged_stats(@files.map(&.stats)))
            @files.each do |file|
              DataFiles.insert(commit, @state, file, row_id_start: first)
              first += file.record_count
            end
          end
          @inlined.each do |set|
            commit.changes.add("inlined_insert", table_id)
            # DuckDB's conflict checks tell inlined commits apart by their file identifiers
            commit.file_id
            insert_inlined(commit, set)
          end
        end

        private def merged_stats(files : Array(Array(FileStats))) : Array(FileStats)
          TableStats.merged(files, @state.columns)
        end

        private def insert_inlined(commit : Commit, rows : RowSet) : Nil
          conn, backend = commit.conn, commit.catalog.backend
          table = Inlining.current_table(commit, @state)
          given = rows.row_ids
          count = rows.rows
          stats = Stats.collect(@state.columns, rows.batches, skip: @settings.skip_stats_columns)
          next_id = TableStats.add(commit, @state, count, given ? 0_i64 : count, 0_i64, stats)
          columns = @state.columns
          values = [] of Row
          rows.batches.each_with_index do |batch, b|
            batch.physical_row_count.times do |i|
              row = Row.new(columns.size + 3)
              row << (given ? given[b][i] : next_id) << commit.snapshot_id << nil
              next_id += 1
              columns.each_with_index { |column, c| row << backend.inlined_write(Inlined.encode(Scalars.get(batch[c], i), column), column.type) }
              values << row
            end
          end
          conn.insert(table, commit.catalog.inlined_columns.to_a + @state.columns.map(&.name), values)
        end

        # Deletes the files that were written and frees memory, after a failure.
        def discard : Nil
          @writer.discard
          release
        end

        def release : Nil
          @inlined.each(&.release)
          @inlined.clear
        end
      end

      # :nodoc:
      module DataFiles
        extend self

        # Adds `file` to the table with all that belongs to it, and returns its identifier.
        def insert(commit : Commit, state : TableState, file : NewFile, row_id_start : Int64?, begin_snapshot : Int64 = commit.snapshot_id, partial_max : Int64? = nil, id : Int64? = nil, end_snapshot : Int64? = nil) : Int64
          table_id = state.info.table_id
          id ||= commit.file_id
          mapping_id = file.mapping.try { |mapping| insert_mapping(commit, table_id, mapping) }
          path, relative = commit.catalog.storage.relative(file.path, state.info.path)
          commit.insert("ducklake_data_file", {
            "data_file_id" => id, "table_id" => table_id, "begin_snapshot" => begin_snapshot, "end_snapshot" => end_snapshot, "path" => path, "path_is_relative" => relative,
            "file_format" => "parquet", "record_count" => file.record_count, "file_size_bytes" => file.size, "footer_size" => file.footer_size,
            "row_id_start" => row_id_start, "partition_id" => file.partition.try(&.[0]), "mapping_id" => mapping_id, "partial_max" => partial_max,
            "row_group_count" => file.row_groups.to_i64, "encryption_key" => file.encryption_key.try(&.to_base64),
          })
          rows = file.stats.map do |stats|
            exact = stats.min ? true : nil
            [id, table_id, stats.column_id, stats.column_size, stats.value_count, stats.null_count, stats.min, stats.max, stats.contains_nan, exact, exact, stats.extra] of Value
          end
          commit.insert("ducklake_file_column_stats", ["data_file_id", "table_id", "column_id", "column_size_bytes", "value_count", "null_count", "min_value", "max_value", "contains_nan", "min_is_exact", "max_is_exact", "extra_stats"], rows)
          file.partition.try do |_, values|
            commit.insert("ducklake_file_partition_value", ["data_file_id", "table_id", "partition_key_index", "partition_value"],
              values.map_with_index { |value, i| [id, table_id, i.to_i64, value] of Value })
          end
          id
        end

        # Adds the delete file `entry` for the data file `data_file_id`.
        def insert_deletes(commit : Commit, state : TableState, entry : NewDeletes, data_file_id : Int64, id : Int64? = nil, end_snapshot : Int64? = nil) : Nil
          path, relative = commit.catalog.storage.relative(entry.path, state.info.path)
          first, last = entry.first_snapshot || commit.snapshot_id, entry.last_snapshot || commit.snapshot_id
          commit.insert("ducklake_delete_file", {
            "delete_file_id" => id || commit.file_id, "table_id" => state.info.table_id, "begin_snapshot" => first, "end_snapshot" => end_snapshot, "data_file_id" => data_file_id,
            "path" => path, "path_is_relative" => relative, "format" => entry.format, "delete_count" => entry.count, "file_size_bytes" => entry.size,
            "footer_size" => entry.footer_size, "partial_max" => last > first ? last : nil, "row_group_count" => entry.row_groups.try(&.to_i64),
            "encryption_key" => entry.encryption_key.try(&.to_base64),
          })
        end

        # Ends data files and their delete files.
        def finish(commit : Commit, files : Array(DataFileInfo)) : Nil
          ids = files.map(&.data_file_id)
          commit.finish("ducklake_data_file", "data_file_id", ids)
          commit.finish("ducklake_delete_file", "data_file_id", ids)
        end

        # Removes delete files whose deletes are all in new ones.
        def remove_deletes(commit : Commit, files : Array(DeleteFileInfo)) : Nil
          SQL.each_list(files.map(&.delete_file_id)) do |list, count|
            changed = commit.conn.exec("DELETE FROM ducklake_delete_file WHERE delete_file_id IN (#{list})")
            raise ConflictError.new("Conflict: another commit replaced a DuckLake delete file") unless changed == count
          end
          commit.schedule_deletion(files.map { |file| {file.delete_file_id, file.path} })
        end

        # Files with the same columns share a mapping.
        private def insert_mapping(commit : Commit, table_id : Int64, mapping : Array(FileReader::MappedColumn)) : Int64
          wanted = mapping.to_set
          commit.conn.query("SELECT mapping_id FROM ducklake_column_mapping WHERE table_id = ? AND type = 'map_by_name' ORDER BY mapping_id DESC LIMIT 16", [table_id] of Value).each do |row|
            entries = commit.conn.query("SELECT source_name, target_field_id, is_partition, column_id, parent_column FROM ducklake_name_mapping WHERE mapping_id = ?", [row[0]])
            existing = FileReader.mapped_columns(entries.group_by { |entry| SQL.int?(entry[4]) }, nil, 0)
            return SQL.int(row[0]) if existing.to_set == wanted
          end
          id = commit.file_id
          commit.insert("ducklake_column_mapping", {"mapping_id" => id, "table_id" => table_id, "type" => "map_by_name"})
          rows = [] of Row
          mapping.each { |column| mapping_rows(rows, id, column, nil) }
          commit.insert("ducklake_name_mapping", ["mapping_id", "column_id", "source_name", "target_field_id", "is_partition", "parent_column"], rows)
          id
        end

        private def mapping_rows(rows : Array(Row), id : Int64, column : FileReader::MappedColumn, parent : Int64?) : Nil
          index = rows.size.to_i64
          rows << [id, index, column.source_name, column.column_id, column.partition, parent] of Value
          column.children.each { |child| mapping_rows(rows, id, child, index) }
        end

        # Removes data files and everything about them from the catalog, for a merge.
        def remove(commit : Commit, files : Array(DataFileInfo)) : Nil
          remove(commit.conn, "ducklake_data_file", "data_file_id", files.map(&.data_file_id))
          remove_details(commit.conn, files.map(&.data_file_id))
          commit.schedule_deletion(files.map { |file| {file.data_file_id, file.path} })
        end

        # Removes what other tables have about data files.
        def remove_details(conn : Connection, ids : Array(Int64)) : Nil
          %w(ducklake_file_column_stats ducklake_file_variant_stats ducklake_file_partition_value).each { |table| remove(conn, table, "data_file_id", ids) }
        end

        # Deletes the rows of `table` with one of `ids` in the column `key`.
        def remove(conn : Connection, table : String, key : String, ids : Array(Int64)) : Nil
          SQL.each_list(ids) { |list, _| conn.exec("DELETE FROM #{table} WHERE #{key} IN (#{list})") }
        end
      end

      # :nodoc:
      module Inlining
        extend self

        # Returns `true` if a table with `columns` can have inlined data tables. Their first
        # columns have fixed names, and databases limit the number of columns.
        #
        # DuckDB keeps no geometry in the catalog database, and Variants only since version 1.1.
        # It cannot read lists of JSON from there, not even its own.
        def possible?(columns : Array(ColumnInfo), catalog : Catalog) : Bool
          reserved = INLINED_COLUMNS.to_a + INLINED_COLUMNS_1_0.to_a
          return false unless columns.size < 1500 && columns.none? { |column| reserved.includes?(column.name.downcase) }
          columns.none? do |column|
            column.tree.any? { |part| part.type == "geometry" || (part.type == "variant" && catalog.version == "1.0") || (part.type == "list" && part.children[0].type == "json") }
          end
        end

        # Returns `true` if the catalog database can store the values of `rows`. Nested ones are
        # text, in which PostgreSQL has no NUL character.
        def storable?(rows : RowSet, columns : Array(ColumnInfo), catalog : Catalog) : Bool
          return true if catalog.backend.inlined_nul? || columns.none?(&.nested?)
          columns.each_with_index do |column, i|
            next unless column.nested? && column.leaves.any?(&.type.in?("varchar", "json"))
            rows.batches.each do |batch|
              batch.physical_row_count.times { |row| return false if nul?(Scalars.get(batch[i], row)) }
            end
          end
          true
        end

        private def nul?(value : Scalar) : Bool
          case value
          when String then value.includes?('\0')
          when Datums then value.any? { |item| nul?(item) }
          else             false
          end
        end

        # Returns the name of the inlined data table for new rows, creating it if needed.
        def current_table(commit : Commit, state : TableState) : String
          conn, table_id = commit.conn, state.info.table_id
          newest = conn.query_one?("SELECT table_name, schema_version FROM ducklake_inlined_data_tables WHERE table_id = ? ORDER BY schema_version DESC LIMIT 1", [table_id] of Value)
          changed = conn.query_one?("SELECT MAX(schema_version) FROM ducklake_schema_versions WHERE table_id = ?", [table_id] of Value).try { |row| SQL.int?(row[0]) }
          return SQL.str(newest[0]) if newest && (changed.nil? || SQL.int(newest[1]) >= changed)
          # Other clients only look for new inlined tables when the schema version changes.
          commit.schema_changed
          create(commit, table_id, state.columns, changed || commit.schema_version)
        end

        # Creates and registers an inlined data table for rows with `columns`.
        def create(commit : Commit, table_id : Int64, columns : Array(ColumnInfo), schema_version : Int64) : String
          name = "ducklake_inlined_data_#{table_id}_#{schema_version}"
          backend = commit.catalog.backend
          definitions = commit.catalog.inlined_columns.to_a.map { |column| "#{column} BIGINT" }
          columns.each { |column| definitions << "#{SQL.quote(column.name)} #{backend.inlined_type(column.type)}" }
          commit.conn.exec("CREATE TABLE #{name} (#{definitions.join(", ")})")
          commit.insert("ducklake_inlined_data_tables", {"table_id" => table_id, "table_name" => name, "schema_version" => schema_version})
          name
        end

        # Drops inlined data tables that hold no rows and that no new rows go to.
        def drop_empty(commit : Commit, table_id : Int64) : Nil
          rows = commit.conn.query("SELECT table_name, schema_version FROM ducklake_inlined_data_tables WHERE table_id = ? ORDER BY schema_version", [table_id] of Value)
          rows.each_with_index do |row, i|
            name = SQL.str(row[0])
            next if i == rows.size - 1 || !commit.conn.query("SELECT 1 FROM #{SQL.quote(name)} LIMIT 1").empty?
            commit.conn.exec("DELETE FROM ducklake_inlined_data_tables WHERE table_id = ? AND schema_version = ?", [table_id, row[1]] of Value)
            commit.conn.exec("DROP TABLE #{SQL.quote(name)}")
          end
        end
      end
    end
  end
end
