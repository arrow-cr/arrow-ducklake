module Arrow
  module DuckLake
    module SQL
      # :nodoc:
      #
      # Rewrites the files of one table without changing its rows.
      class Compactor
        private record Group, columns : Array(ColumnInfo), partition : {Int64, Array(String?)}?, files : Array(DataFileInfo)

        @state : TableState
        @base : SnapshotInfo
        @settings : Settings
        @files : FileSet
        @partitions : Hash(Int64, Array(String?))
        @maps : Hash(Int64, Array(FileReader::MappedColumn))
        @touched : Set(Int64)

        def initialize(@catalog : Catalog, @table_id : Int64, @pool : Arrow::MemoryPool)
          @base, @state, @settings, @files, @partitions, @maps, @touched = @catalog.backend.read do |conn|
            base = @catalog.latest(conn)
            state = TableState.load(conn, @catalog.storage, base, @table_id) || raise NotFoundError.new("DuckLake table #{@table_id} does not exist")
            files = FileSet.load(conn, @catalog, state, inlined: false)
            {base, state, @catalog.settings(conn, state.info), files, load_partitions(conn), FileReader.maps(conn, files.files), touched(conn)}
          end
          @writers = [] of FileWriter
        end

        private def load_partitions(conn : Connection) : Hash(Int64, Array(String?))
          result = {} of Int64 => Array(String?)
          conn.query("SELECT data_file_id, partition_value FROM ducklake_file_partition_value WHERE table_id = ? ORDER BY data_file_id, partition_key_index", [@table_id] of Value).each do |row|
            (result[SQL.int(row[0])] ||= [] of String?) << SQL.str?(row[1])
          end
          result
        end

        # Data files with deletes, at any snapshot.
        private def touched(conn : Connection) : Set(Int64)
          rows = conn.query("SELECT DISTINCT data_file_id FROM ducklake_delete_file WHERE table_id = ?", [@table_id] of Value)
          name = "ducklake_inlined_delete_#{@table_id}"
          rows.concat(conn.query("SELECT DISTINCT file_id FROM #{name}")) if conn.table_exists?(name)
          rows.map { |row| SQL.int(row[0]) }.to_set
        end

        def merge(min_size : Int64?, max_size : Int64?, max_files : Int32?) : CompactionResult?
          target = @settings.target_file_size
          limit = Math.min(max_size || target, target)
          files = @files.files.select { |file| file.file_size_bytes < limit && file.file_size_bytes >= (min_size || 0) && !@touched.includes?(file.data_file_id) }
          files.sort_by! { |file| {file.begin_snapshot, file.row_id_start || -1_i64, file.data_file_id} }
          files = files.first(max_files) if max_files
          groups = group(files, writer(@state).group_size) { |file| merge_columns(file) }.select { |group| group.files.size > 1 }
          return if groups.empty?
          written = [] of {NewFile, Int64, Int64}
          commit(Claims.new.compact(@table_id), groups) do
            groups.each { |group| write(group, written, snapshots: true) }
            ->(commit : Commit) do
              DataFiles.remove(commit, groups.flat_map(&.files))
              written.each { |file, first, last| DataFiles.insert(commit, @state, file, nil, first, last > first ? last : nil) }
              resize(commit, written.sum(0_i64, &.[0].size) - groups.sum { |group| group.files.sum(0_i64, &.file_size_bytes) })
              commit.changes.add("merge_adjacent", @table_id)
            end
          end.try { |id| CompactionResult.new(id, groups.sum(&.files.size), written.size) }
        end

        def rewrite(threshold : Float64?) : CompactionResult?
          threshold ||= @settings.rewrite_delete_threshold
          files = @files.files.select do |file|
            deleted = file.record_count - @files.row_count(file)
            deleted > 0 && deleted / file.record_count >= threshold
          end
          groups = group(files, writer(@state).group_size) { @state.columns }
          return if groups.empty?
          written = [] of {NewFile, Int64, Int64}
          commit(Claims.new.compact(@table_id), groups) do
            groups.each { |group| write(group, written, snapshots: false) }
            ->(commit : Commit) do
              DataFiles.finish(commit, groups.flat_map(&.files))
              written.each { |file, _, _| DataFiles.insert(commit, @state, file, nil) }
              TableStats.recount(commit, @table_id)
              TableStats.rebuild(commit, @state)
              commit.changes.add("rewrite_delete", @table_id)
            end
          end.try { |id| CompactionResult.new(id, groups.sum(&.files.size), written.size) }
        end

        private def resize(commit : Commit, bytes : Int64) : Nil
          commit.stats_changed
          commit.conn.exec("UPDATE ducklake_table_stats SET file_size_bytes = file_size_bytes + ? WHERE table_id = ?", [bytes, @table_id] of Value)
        end

        # Columns for joining `file` with others: the current ones if they still have all that the
        # table had when the file was written.
        private def merge_columns(file : DataFileInfo) : Array(ColumnInfo)
          columns = @state.columns_at(file.partial_max || file.begin_snapshot)
          preserved?(columns) && preserved?(@state.columns_at(file.begin_snapshot)) ? @state.columns : columns
        end

        private def preserved?(columns : Array(ColumnInfo)) : Bool
          columns.all? { |column| @state.columns.any?(&.covers?(column)) }
        end

        # Divides files into groups that can become one file, each about `target` bytes large.
        private def group(files : Array(DataFileInfo), target : Int64, & : DataFileInfo -> Array(ColumnInfo)) : Array(Group)
          groups = [] of Group
          open = {} of { {Int64?, Array(String?)?}, Array({Int64, String}) } => {Group, Int64}
          files.each do |file|
            columns = yield file
            partition = file.partition_id.try { |id| @partitions[file.data_file_id]?.try { |values| {id, values} } }
            key = { {partition.try(&.[0]), partition.try(&.[1])}, columns.flat_map(&.tree).map { |column| {column.column_id, column.type} } }
            group, size = open[key]? || {nil, 0_i64}
            # closer to the target without this file
            if group.nil? || (size + file.file_size_bytes - target).abs >= (size - target).abs
              group = Group.new(columns, partition, [] of DataFileInfo)
              groups << group
              size = 0_i64
            end
            group.files << file
            open[key] = {group, size + file.file_size_bytes}
          end
          groups
        end

        # Writes the rows of a group, with the first and last snapshot of each new file.
        private def write(group : Group, written : Array({NewFile, Int64, Int64}), snapshots : Bool) : Nil
          state = @state.with_columns(group.columns)
          reader = FileReader.new(@catalog, state, group.files, @maps)
          writer = writer(state)
          directory = writer.directory(group.files[0].path)
          files = if writer.streams?
                    writer.write_stream(group.partition, directory) do |stream|
                      group.files.each { |file| read(reader, file, state) { |batch, ids, inserted| stream.add(batch, ids, snapshots ? inserted : nil) } }
                    end
                  else
                    write_whole(group, reader, state, writer, directory, snapshots)
                  end
          files.each { |file, first, last| written << {retyped(file, group.columns), first, last} }
        end

        # Has all rows of the group in memory.
        private def write_whole(group : Group, reader : FileReader, state : TableState, writer : FileWriter, directory : String, snapshots : Bool) : Array({NewFile, Int64, Int64})
          inserted = [] of Array(Int64)
          rows = RowSet.new([] of Arrow::RecordBatch, [] of Array(Int64), snapshots ? inserted : nil)
          begin
            group.files.each do |file|
              read(reader, file, state) do |batch, ids, times|
                rows.batches << batch.retain
                rows.row_ids.not_nil! << ids
                inserted << times
              end
            end
            first, last = inserted.min_of? { |part| part.min? || Int64::MAX } || 0_i64, inserted.max_of? { |part| part.max? || 0_i64 } || 0_i64
            writer.write_group(rows, group.partition, directory).map { |file| {file, first, last} }
          ensure
            rows.release
          end
        end

        # Yields the rows of a file that are not deleted, with their row ids and snapshots. The batches are
        # released afterwards.
        private def read(reader : FileReader, file : DataFileInfo, state : TableState, & : Arrow::RecordBatch, Array(Int64), Array(Int64) ->) : Nil
          deleted = reader.deleted_positions(file, @files, @pool)
          return if deleted.size == file.record_count
          width = state.columns.size
          stream = reader.open(file, state.columns, @pool, row_ids: true, snapshots: true)
          position = 0_i64
          cursor = 0
          begin
            while batch = stream.next_batch
              begin
                live = Array(UInt32).new(batch.physical_row_count)
                batch.physical_row_count.times do |row|
                  if cursor < deleted.size && deleted[cursor] == position + row
                    cursor += 1
                  else
                    live << row.to_u32
                  end
                end
                position += batch.physical_row_count
                next if live.empty?
                whole = live.size == batch.physical_row_count
                taken = whole ? batch.retain : SQL.take(batch, live, @pool)
                begin
                  ids = Array(Int64).new(live.size) { |i| Scalars.get(taken[width], i).as(Int64) }
                  inserted = Array(Int64).new(live.size) { |i| Scalars.get(taken[width + 1], i).as(Int64) }
                  rows = Arrow::RecordBatch.new(state.schema, taken.columns.first(width).map(&.retain.as(Arrow::ColumnArray)), live.size)
                  begin
                    yield rows, ids, inserted
                  ensure
                    rows.release
                  end
                ensure
                  taken.release
                end
              ensure
                batch.release
              end
            end
          ensure
            stream.close
          end
        end

        # Statistics always follow the current types.
        private def retyped(file : NewFile, columns : Array(ColumnInfo)) : NewFile
          NewFile.new(file.path, file.record_count, file.size, file.footer_size, file.row_groups, Stats.retype(file.stats, columns, @state.columns), file.partition, file.keeps_row_ids?, file.encryption_key)
        end

        private def writer(state : TableState) : FileWriter
          FileWriter.new(@catalog.storage, state, @settings, @pool).tap { |writer| @writers << writer }
        end

        # Runs the block to write files, and then the proc it returns to commit them.
        private def commit(claims : Claims, groups : Array(Group), & : -> Proc(Commit, Nil)) : Int64
          groups.each(&.files.each { |file| claims.file(@table_id, file.data_file_id) })
          keep = false
          begin
            apply = yield
            id = @catalog.commit(@base, [claims]) { |commit| apply.call(commit) }
            keep = true
            id
          rescue ex : CommitUnknownError
            keep = true
            raise ex
          ensure
            @writers.each(&.discard) unless keep
          end
        end

        # An inlined data table with all of its rows, also those deleted since.
        private record Rows, columns : Array(ColumnInfo), rows : InlinedRows

        def flush : CompactionResult?
          tables, deletes = @catalog.backend.read do |conn|
            raise ConflictError.new("The DuckLake catalog changed") unless @catalog.latest(conn).snapshot_id == @base.snapshot_id
            _, first, _ = @catalog.inlined_columns
            found = @catalog.inlined_tables(conn, @table_id).map do |table|
              Rows.new(table.columns, @catalog.query_inlined(conn, table, "#{first} <= ?", [@base.snapshot_id] of Value))
            end
            {found.reject(&.rows.rows.empty?), inlined_deletes(conn)}
          end
          return if tables.empty? && deletes.empty?
          written = [] of {NewFile, Int64, Int64, Int64}
          new_deletes = [] of {NewDeletes, Array(DeleteFileInfo)}
          attached = {} of Int32 => NewDeletes
          commit(Claims.new.flush(@table_id), [] of Group) do
            tables.each { |table| flush(table, written, attached) }
            deletes.each { |file, positions| flush_deletes(file, positions, new_deletes) }
            ->(commit : Commit) do
              written.each_with_index do |(file, first, last, row_id), i|
                id = DataFiles.insert(commit, @state, file, row_id, first, last > first ? last : nil)
                attached[i]?.try { |entry| DataFiles.insert_deletes(commit, @state, entry, id) }
              end
              DataFiles.remove_deletes(commit, new_deletes.flat_map(&.[1]))
              new_deletes.each { |entry, _| DataFiles.insert_deletes(commit, @state, entry, entry.data_file_id) }
              resize(commit, written.sum(0_i64, &.[0].size))
              clear(commit, tables)
              commit.changes.add("deleted_from_table", @table_id) unless new_deletes.empty?
              commit.changes.add("inline_flush", @table_id)
            end
          end.try { |id| CompactionResult.new(id, 0, written.size + new_deletes.size) }
        end

        # Removes what was written to files from the catalog database.
        private def clear(commit : Commit, tables : Array(Rows)) : Nil
          _, first, last = @catalog.inlined_columns
          id = @base.snapshot_id
          tables.each do |table|
            commit.conn.exec("DELETE FROM #{SQL.quote(table.rows.table.name)} WHERE #{first} <= ? AND (#{last} IS NULL OR #{last} <= ?)", [id, id] of Value)
          end
          name = "ducklake_inlined_delete_#{@table_id}"
          commit.conn.exec("DELETE FROM #{name} WHERE begin_snapshot <= ?", [id] of Value) if commit.conn.table_exists?(name)
          Inlining.drop_empty(commit, @table_id)
        end

        private def flush(table : Rows, written : Array({NewFile, Int64, Int64, Int64}), attached : Hash(Int32, NewDeletes)) : Nil
          columns = preserved?(table.columns) ? @state.columns : table.columns
          spec = @state.partition
          spec = nil if spec && !spec.fields.all? { |field| columns.any? { |column| column.column_id == field.column_id && column.type == @state.columns.find!(&.column_id.== field.column_id).type } }
          state = @state.with_columns(columns, spec)
          versions = {} of {Int64, Int64} => Int64
          ids, inserted = [] of Int64, [] of Int64
          table.rows.rows.each do |row|
            id, first = SQL.int(row[0]), SQL.int(row[1])
            ids << id
            inserted << first
            SQL.int?(row[2]).try { |last| versions[{id, first}] = last }
          end
          batches = [] of Arrow::RecordBatch
          rows = RowSet.new(batches, [] of Array(Int64), [] of Array(Int64))
          begin
            stream = InlinedStream.new(table.rows, columns, state.schema, nil, @pool)
            position = 0
            while batch = stream.next_batch
              batches << batch
              rows.row_ids.not_nil! << ids[position, batch.physical_row_count]
              rows.snapshots.not_nil! << inserted[position, batch.physical_row_count]
              position += batch.physical_row_count
            end
            writer(state).write(rows).each do |file|
              first, last, row_id, deletes = contents(file, state, versions)
              attached[written.size] = deletes if deletes
              written << {retyped(file, columns), first, last, row_id}
            end
          ensure
            rows.release
          end
        end

        # Reads back which rows a new file has, since sorting and partitioning moved them.
        private def contents(file : NewFile, state : TableState, versions : Hash({Int64, Int64}, Int64)) : {Int64, Int64, Int64, NewDeletes?}
          info = DataFileInfo.new(0_i64, 0_i64, nil, file.path, file.record_count, file.size, file.footer_size, nil, nil, nil, nil, file.encryption_key)
          first, last, row_id = Int64::MAX, 0_i64, Int64::MAX
          positions, ends = [] of Int64, [] of Int64
          position = 0_i64
          stream = FileReader.new(@catalog, state, [info], {} of Int64 => Array(FileReader::MappedColumn)).open(info, [] of ColumnInfo, @pool, row_ids: true, snapshots: true)
          begin
            while batch = stream.next_batch
              batch.physical_row_count.times do |i|
                id, inserted = Scalars.get(batch[0], i).as(Int64), Scalars.get(batch[1], i).as(Int64)
                first, last, row_id = Math.min(first, inserted), Math.max(last, inserted), Math.min(row_id, id)
                if ended = versions[{id, inserted}]?
                  positions << position + i
                  ends << ended
                end
              end
              position += batch.physical_row_count
              batch.release
            end
          ensure
            stream.close
          end
          return {first, last, row_id, nil} if positions.empty?
          {first, last, row_id, writer(@state).write_deletes(info, positions, ends)}
        end

        # Deletes in the catalog database by data file, with the snapshot of each. Files that left
        # the table count too, since old snapshots have them.
        private def inlined_deletes(conn : Connection) : Array({DataFileInfo, Array({Int64, Int64})})
          name = "ducklake_inlined_delete_#{@table_id}"
          result = [] of {DataFileInfo, Array({Int64, Int64})}
          return result unless conn.table_exists?(name)
          conn.query("SELECT file_id, row_id, begin_snapshot FROM #{name} WHERE begin_snapshot <= ? ORDER BY file_id, row_id", [@base.snapshot_id] of Value).group_by(&.first).each do |id, rows|
            row = conn.query_one?("SELECT #{FileSet::DATA_FILE_COLUMNS} FROM ducklake_data_file WHERE data_file_id = ?", [id])
            next unless row
            file = FileSet.data_file(row, @catalog.storage, @state.info.path)
            result << {file, rows.map { |entry| {SQL.int(entry[1]), SQL.int(entry[2])} }}
            @delete_files[file.data_file_id] = conn.query("SELECT #{FileSet::DELETE_FILE_COLUMNS} FROM ducklake_delete_file WHERE data_file_id = ?", [id])
              .map { |entry| FileSet.delete_file(entry, @catalog.storage, @state.info.path) }
          end
          result
        end

        @delete_files = {} of Int64 => Array(DeleteFileInfo)

        # Writes all deletes of a data file to one new delete file, which replaces the others.
        private def flush_deletes(file : DataFileInfo, positions : Array({Int64, Int64}), result : Array({NewDeletes, Array(DeleteFileInfo)})) : Nil
          deleted = positions.to_h
          replaced = @delete_files[file.data_file_id]
          reader = FileReader.new(@catalog, @state, [file], @maps)
          replaced.each do |old|
            reader.read_deletes(old, file.record_count, @pool).each do |position, snapshot|
              deleted.update(position) { |known| Math.min(known, snapshot || old.begin_snapshot) } if deleted.has_key?(position)
              deleted[position] ||= snapshot || old.begin_snapshot
            end
          end
          sorted = deleted.keys.sort!
          result << {writer(@state).write_deletes(file, sorted, sorted.map { |position| deleted[position] }), replaced}
        end
      end
    end
  end
end
