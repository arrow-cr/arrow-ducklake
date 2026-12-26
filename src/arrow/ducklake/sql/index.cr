module Arrow
  module DuckLake
    module SQL
      # :nodoc:
      #
      # The data files of a table at a snapshot, with the statistics that plans asked for.
      class FileIndex
        # A column by the versions of its type, which tell what its statistics mean.
        alias Key = {Int64, String, Array({Int64, String})}

        # Partition values of a file, by column and transform.
        alias PartitionValues = Array({PartitionField, String?})

        # Statistics of the files whose identifiers are below `until`.
        private record Loaded, stats : Hash(Int64, Arrow::Stats::ColumnStats), until : Int64

        # What is deleted from the files, and whether tables with inlined rows exist.
        record Deletes, files : Hash(Int64, DeleteFileInfo), inlined : Hash(Int64, Array(Int64)), inlined_tables : Bool

        # Data files by their identifiers.
        getter files : Array(DataFileInfo)
        getter snapshot : SnapshotInfo
        # Where the files of the table are.
        getter path : String

        @lock = Sync::Mutex.new
        @stats = {} of Key => Loaded
        @partitions : {Hash(Int64, PartitionValues), Int64}?
        @deletes : Deletes?
        # Statistics by column that came with the files, if those are not all of the table.
        @given : Hash(Int64, Hash(Int64, FileStats))?
        # Number of files that the table has.
        getter total : Int32

        def initialize(@table_id : Int64, @path, @snapshot, @files, total : Int32? = nil, @given = nil)
          @total = total || @files.size
        end

        # Whether files without rows that match the predicates of a scan are missing.
        def filtered? : Bool
          !@given.nil?
        end

        # Returns this index with the files of a later snapshot.
        def advance(snapshot : SnapshotInfo, files : Array(DataFileInfo)) : FileIndex
          FileIndex.new(@table_id, @path, snapshot, files).tap { |index| @lock.synchronize { index.adopt(@stats, @partitions) } }
        end

        protected def adopt(stats : Hash(Key, Loaded), @partitions) : Nil
          @stats = stats.dup
        end

        # Number of entries that this index holds.
        def weight : Int64
          @lock.synchronize do
            deletes = @deletes.try { |found| found.files.size.to_i64 + found.inlined.sum(0_i64, &.[1].size) } || 0_i64
            @files.size.to_i64 * (1 + @stats.size + (@partitions ? 1 : 0)) + deletes
          end
        end

        # Returns the deletes at `#snapshot`, which the block reads the first time. Every change to them makes a snapshot.
        def deletes(& : -> Deletes) : Deletes
          @lock.synchronize { @deletes } || (yield).tap { |found| @lock.synchronize { @deletes = found } }
        end

        # Returns the statistics of a column by the identifiers of files, where the catalog has some.
        def stats(conn : Connection, key : Key, & : FileStats, DataFileInfo -> Arrow::Stats::ColumnStats?) : Hash(Int64, Arrow::Stats::ColumnStats)
          known = @lock.synchronize { @stats[key]? }
          return known.stats if known && known.until >= @snapshot.next_file_id
          stats = known ? kept(known.stats) : {} of Int64 => Arrow::Stats::ColumnStats
          if given = @given.try(&.[key[0]]?)
            @files.each do |file|
              value = given[file.data_file_id]?.try { |entry| yield entry, file }
              stats[file.data_file_id] = value if value
            end
            return stats
          end
          return stats if @files.empty?
          args = [@table_id, key[0]]
          args << known.until if known
          conn.each(<<-SQL, args, STATS_KINDS) do |row|
            SELECT data_file_id, value_count, null_count, min_value, max_value, contains_nan
            FROM ducklake_file_column_stats WHERE table_id = ? AND column_id = ? #{"AND data_file_id >= ?" if known} #{listed}
            SQL
            next unless file = file?(SQL.int(row[0]))
            entry = FileIndex.file_stats(key[0], row, 1)
            if value = yield entry, file
              stats[file.data_file_id] = value
            end
          end
          @lock.synchronize { @stats[key] = Loaded.new(stats, @snapshot.next_file_id) }
          stats
        end

        # Kinds of the identifier of a file and what `file_stats` reads.
        private STATS_KINDS = "iiissb"

        # :nodoc:
        #
        # Reads value count, null count, bounds and whether there are NaN from `row`, from `first` on.
        def self.file_stats(column_id : Int64, row : Row, first : Int32) : FileStats
          FileStats.new(column_id, SQL.int?(row[first]), SQL.int?(row[first + 1]), SQL.str?(row[first + 2]), SQL.str?(row[first + 3]), row[first + 4].nil? ? nil : SQL.bool(row[first + 4]))
        end

        # Condition that spares the database to send what belongs to other files.
        private def listed : String?
          "AND data_file_id IN (#{@files.join(", ", &.data_file_id)})" if filtered? && @files.size <= 1000
        end

        # Returns the partition values by the identifiers of files.
        def partitions(conn : Connection) : Hash(Int64, PartitionValues)
          values, from = @lock.synchronize { @partitions } || {nil, 0_i64}
          return values if values && from >= @snapshot.next_file_id
          values = values ? kept(values) : {} of Int64 => PartitionValues
          fields = {} of {Int64?, Int64} => PartitionField
          return values if @files.none?(&.partition_id)
          conn.query("SELECT partition_id, partition_key_index, column_id, transform FROM ducklake_partition_column WHERE table_id = ?", [@table_id] of Value).each do |row|
            fields[{SQL.int?(row[0]), SQL.int(row[1])}] = PartitionField.new(SQL.int(row[2]), SQL.str(row[3]))
          end
          unless fields.empty?
            conn.each("SELECT data_file_id, partition_key_index, partition_value FROM ducklake_file_partition_value WHERE table_id = ? AND data_file_id >= ? #{listed}", [@table_id, from], "iis") do |row|
              next unless (file = file?(SQL.int(row[0]))) && (field = fields[{file.partition_id, SQL.int(row[1])}]?)
              (values[file.data_file_id] ||= PartitionValues.new) << {field, SQL.str?(row[2])}
            end
          end
          @lock.synchronize { @partitions = {values, @snapshot.next_file_id} }
          values
        end

        private def file?(id : Int64) : DataFileInfo?
          file = @files.bsearch { |candidate| candidate.data_file_id >= id }
          file if file && file.data_file_id == id
        end

        # Copies the entries, without those of most files that are gone.
        private def kept(entries : Hash(Int64, T)) : Hash(Int64, T) forall T
          return entries.dup if entries.size <= 2 * @files.size
          entries.select { |id, _| file?(id) }
        end
      end

      # :nodoc:
      #
      # Remembers the files of tables at the last snapshot that was read.
      #
      # Commits only add files and end others, so that the next plan reads what is new. After a
      # compaction, or if snapshots in between have expired, it reads all of them again.
      # Older snapshots are never served from here: compaction changes which files they have.
      class FileCache
        # Most entries that are kept, over all tables.
        LIMIT = 2_000_000_i64
        # Most commits that are followed.
        private MAX_COMMITS = 1000

        # Changes that replace files of earlier snapshots.
        private REWRITES = {"compacted_table", "merge_adjacent", "rewrite_delete", "inline_flush"}

        def initialize(@limit : Int64 = LIMIT)
          @lock = Sync::Mutex.new
          # the least recently used table comes first
          @tables = {} of Int64 => FileIndex
        end

        # Tables that a plan has asked for with predicates.
        @asked = Set(Int64).new

        # Returns the files of the table at the snapshot of `state`, which is the last one if `latest`.
        #
        # Those without rows that match `predicates` can be missing. That is faster if there is only
        # one plan, so the next one for the same table loads all of them and then they stay here.
        def fetch(conn : Connection, storage : Storage, state : TableState, latest : Bool, predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate) : FileIndex
          table_id = state.info.table_id
          known = latest ? @lock.synchronize { @tables[table_id]? } : nil
          if known.nil? && !predicates.empty? && conn.filters_files? && (!latest || first?(table_id))
            filter = FileFilter.new(state, predicates)
            return FileCache.load(conn, storage, state, filter) unless filter.empty? || filter.wide?(conn)
          end
          return FileCache.load(conn, storage, state) unless latest
          index = known.try { |candidate| current(conn, storage, state, candidate) } || FileCache.load(conn, storage, state)
          store(state.info.table_id, index)
          index
        end

        private def first?(table_id : Int64) : Bool
          @lock.synchronize do
            @asked.clear if @asked.size >= MAX_STATES
            @asked.add?(table_id)
          end
        end

        # Most tables whose definitions are kept.
        private MAX_STATES = 1024

        @states = {} of Int64 => TableState

        # Returns the definition of a table at `snapshot`, which must be the last one. The block
        # reads it. A change to it makes a snapshot, so while there is none it stays as it is.
        def state(table_id : Int64, snapshot : SnapshotInfo, & : -> TableState?) : TableState?
          known = @lock.synchronize { @states[table_id]? }
          return known if known && same?(known.snapshot, snapshot)
          state = (yield) || return
          state.prepare
          @lock.synchronize do
            @states.delete(table_id)
            @states[table_id] = state
            @states.shift if @states.size > MAX_STATES
          end
          state
        end

        private def store(table_id : Int64, index : FileIndex) : Nil
          @lock.synchronize do
            other = @tables.delete(table_id)
            # another thread can have read a later snapshot
            index = other if other && other.snapshot.snapshot_id > index.snapshot.snapshot_id && other.path == index.path
            @tables[table_id] = index
            total = @tables.each_value.sum(0_i64, &.weight)
            while total > @limit
              total -= (@tables.shift? || break)[1].weight
            end
          end
        end

        private def current(conn : Connection, storage : Storage, state : TableState, known : FileIndex) : FileIndex?
          before, now, table_id = known.snapshot, state.snapshot, state.info.table_id
          return unless known.path == state.info.path
          return known if same?(before, now)
          return unless before.snapshot_id < now.snapshot_id <= before.snapshot_id + MAX_COMMITS
          rows = conn.query(<<-SQL, [before.snapshot_id, now.snapshot_id] of Value)
            SELECT s.snapshot_id, s.snapshot_time, s.schema_version, s.next_catalog_id, s.next_file_id, c.changes_made
            FROM ducklake_snapshot s LEFT JOIN ducklake_snapshot_changes c ON c.snapshot_id = s.snapshot_id
            WHERE s.snapshot_id >= ? AND s.snapshot_id <= ? ORDER BY s.snapshot_id
            SQL
          return unless rows.size == now.snapshot_id - before.snapshot_id + 1 && same?(before, Catalog.snapshot(rows.shift))
          return if rows.any? { |row| rewrites?(SQL.str?(row[5]), table_id) }
          args = [table_id, before.snapshot_id] of Value
          ended = conn.query("SELECT data_file_id FROM ducklake_data_file WHERE table_id = ? AND end_snapshot > ?", args).map { |row| SQL.int(row[0]) }.to_set
          files = ended.empty? ? known.files.dup : known.files.reject { |file| ended.includes?(file.data_file_id) }
          files.concat(FileCache.files(conn, storage, state, before.next_file_id))
          known.advance(now, files)
        end

        # The numbers and the time tell another lake at the same address, such as a restored one.
        private def same?(a : SnapshotInfo, b : SnapshotInfo) : Bool
          a.snapshot_id == b.snapshot_id && a.snapshot_time == b.snapshot_time && a.schema_version == b.schema_version &&
            a.next_catalog_id == b.next_catalog_id && a.next_file_id == b.next_file_id
        end

        private def rewrites?(text : String?, table_id : Int64) : Bool
          return true unless text
          changes = Changes.new.parse(text)
          REWRITES.any? { |kind| changes.includes?(kind, table_id) }
        rescue Arrow::Error
          true
        end

        # Reads the files of a table.
        def self.load(conn : Connection, storage : Storage, state : TableState) : FileIndex
          FileIndex.new(state.info.table_id, state.info.path, state.snapshot, files(conn, storage, state, 0_i64))
        end

        # Reads the files of a table that `filter` does not exclude, with the statistics it looked at.
        def self.load(conn : Connection, storage : Storage, state : TableState, filter : FileFilter) : FileIndex
          table_id, id = state.info.table_id, state.snapshot.snapshot_id
          given = filter.columns.to_h { |column| {column.column_id, {} of Int64 => FileStats} }
          files = FileSet::DATA_FILE_COLUMNS.split(", ")
          visible = "f.table_id = ? AND f.begin_snapshot <= ? AND (f.end_snapshot IS NULL OR f.end_snapshot > ?)"
          args = [table_id, id, id]
          args = args + filter.columns.flat_map { |column| [table_id, column.column_id] } + args
          width = files.size
          # The first part tells how many files there are.
          sql = String.build do |io|
            io << "SELECT COUNT(*), " << Array.new(width + 5 * given.size, "NULL").join(", ") << " FROM ducklake_data_file f WHERE " << visible
            io << " UNION ALL SELECT NULL, " << files.join(", ") { |name| "f.#{name}" }
            filter.columns.each_index do |i|
              {"value_count", "null_count", "min_value", "max_value", "contains_nan"}.each { |name| io << ", " << FileFilter.table(i) << '.' << name }
            end
            io << " FROM ducklake_data_file f"
            filter.columns.each_index do |i|
              table = FileFilter.table(i)
              io << " LEFT JOIN ducklake_file_column_stats " << table << " ON " << table << ".data_file_id = f.data_file_id AND " << table << ".table_id = ? AND " << table << ".column_id = ?"
            end
            io << " WHERE " << visible << " AND (" << filter.excluded << ") IS NOT TRUE"
          end
          total = 0
          found = {} of Int64 => DataFileInfo
          conn.each(sql, args, "i#{FileSet::DATA_FILE_KINDS}#{"iissb" * given.size}") do |row|
            if count = SQL.int?(row[0])
              total = count.to_i
              next
            end
            file = FileSet.data_file(row, storage, state.info.path, 1)
            found[file.data_file_id] = file
            filter.columns.each_with_index do |column, i|
              given[column.column_id][file.data_file_id] = FileIndex.file_stats(column.column_id, row, 1 + width + 5 * i)
            end
          end
          FileIndex.new(table_id, state.info.path, state.snapshot, found.values.sort_by!(&.data_file_id), total, given)
        end

        # Returns the files with identifiers from `first` on.
        def self.files(conn : Connection, storage : Storage, state : TableState, first : Int64) : Array(DataFileInfo)
          id = state.snapshot.snapshot_id
          args = [state.info.table_id, id, id]
          args << first if first > 0
          files = [] of DataFileInfo
          sorted = true
          conn.each(<<-SQL, args, FileSet::DATA_FILE_KINDS) do |row|
            SELECT #{FileSet::DATA_FILE_COLUMNS} FROM ducklake_data_file
            WHERE table_id = ? AND begin_snapshot <= ? AND (end_snapshot IS NULL OR end_snapshot > ?) #{"AND data_file_id >= ?" if first > 0}
            SQL
            file = FileSet.data_file(row, storage, state.info.path)
            sorted &&= files.empty? || files.last.data_file_id <= file.data_file_id
            files << file
          end
          # They usually are, and sorting would take the database longer.
          files.sort_by!(&.data_file_id) unless sorted
          files
        end
      end
    end
  end
end
