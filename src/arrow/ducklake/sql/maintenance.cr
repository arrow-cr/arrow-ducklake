module Arrow
  module DuckLake
    module SQL
      # What a compaction did.
      record CompactionResult, snapshot_id : Int64, files_processed : Int32, files_created : Int32

      # Upkeep of the files. DuckDB offers the same operations as `ducklake_*` functions, and
      # both can run while others read and write.
      class Catalog
        # Age after which files are deleted if neither an argument nor an option says otherwise.
        DEFAULT_FILE_AGE = Leftovers::DEFAULT_AGE

        # Joins small files of the same partition without deleted rows, up to the option
        # `target_file_size`. Old snapshots stay readable. The replaced files are deleted by
        # `#cleanup_old_files`.
        #
        # - `min_file_size`, `max_file_size`: only consider files of at least and below these sizes.
        # - `max_files`: most files to join in each table.
        def merge_adjacent_files(schema : String? = nil, table : String? = nil, min_file_size : Int64? = nil, max_file_size : Int64? = nil, max_files : Int32? = nil, pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : CompactionResult
          compact(schema, table, pool, &.merge(min_file_size, max_file_size, max_files))
        end

        # Writes files anew if at least the share `delete_threshold` of their rows is deleted, by
        # default the option `rewrite_delete_threshold`, or 0.95.
        def rewrite_data_files(schema : String? = nil, table : String? = nil, delete_threshold : Float64? = nil, pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : CompactionResult
          raise ArgumentError.new("delete_threshold must be between 0 and 1") if delete_threshold && !(0 <= delete_threshold <= 1)
          compact(schema, table, pool, &.rewrite(delete_threshold))
        end

        # Moves the rows and deletes that the catalog database holds to files.
        def flush_inlined_data(schema : String? = nil, table : String? = nil, pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : CompactionResult
          compact(schema, table, pool, &.flush)
        end

        # Removes snapshots, after which nobody can read them. The newest one always stays.
        # Returns the removed snapshots. Files that no snapshot needs any longer are deleted by
        # `#cleanup_old_files`.
        #
        # - `older_than`: remove snapshots from before this time. The default is the age in the
        #   option `expire_older_than`.
        # - `older_than_snapshot_id`: remove snapshots before this one.
        # - `snapshot_ids`: remove these snapshots.
        def expire_snapshots(older_than : Time? = nil, older_than_snapshot_id : Int64? = nil, snapshot_ids : Enumerable(Int64)? = nil, dry_run : Bool = false) : Array(SnapshotInfo)
          if older_than.nil? && older_than_snapshot_id.nil? && snapshot_ids.nil?
            age = age_option("expire_older_than") || raise ArgumentError.new("expire_snapshots needs older_than, older_than_snapshot_id or snapshot_ids, or the option expire_older_than")
            older_than = SQL.ago(age)
          end
          wanted = snapshot_ids.try(&.to_set)
          @backend.write do |conn|
            check_version(conn)
            newest = latest(conn).snapshot_id
            expired = conn.query("SELECT #{SNAPSHOT_COLUMNS} FROM ducklake_snapshot ORDER BY snapshot_id").map { |row| snapshot(row) }.select do |entry|
              id = entry.snapshot_id
              id != newest && (older_than.try { |time| entry.snapshot_time < time } || older_than_snapshot_id.try { |limit| id < limit } || wanted.try(&.includes?(id)))
            end
            Expiry.new(self, conn).run(expired.map(&.snapshot_id)) unless dry_run || expired.empty?
            expired
          end
        end

        # Deletes files that were replaced or belong only to removed snapshots, if that happened
        # before `older_than`. Queries that began before can still read them. Returns the paths of the
        # deleted ones: a file that the lake got again with `Table#add_files` stays.
        #
        # The default is the age in the option `delete_older_than`, or `DEFAULT_FILE_AGE`.
        def cleanup_old_files(older_than : Time? = nil, dry_run : Bool = false) : Array(String)
          limit = older_than || deletion_limit
          rows, known = @backend.read do |conn|
            found = conn.query("SELECT data_file_id, path, path_is_relative, schedule_start FROM ducklake_files_scheduled_for_deletion").select { |row| row[3].nil? || SQL.time(row[3]) < limit }
            {found, found.empty? ? KnownFiles.new(@storage) : live_files(conn)}
          end
          # A file can belong to several tables if it was added to them.
          paths = rows.map { |row| @storage.resolve(SQL.str(row[1]), SQL.bool(row[2])) }.uniq!.reject { |path| known.includes?(path) }
          return paths if dry_run || rows.empty?
          paths.each { |path| @storage.delete(path) }
          @backend.write do |conn|
            rows.each_slice(100) do |slice|
              condition = slice.join(" OR ") { "(data_file_id = ? AND path = ?)" }
              conn.exec("DELETE FROM ducklake_files_scheduled_for_deletion WHERE #{condition}", slice.flat_map { |row| row[0, 2] })
            end
          end
          paths
        end

        # Deletes Parquet and Puffin files below the data path that the catalog does not know,
        # such as those of a crashed writer, if they last changed before `older_than`. Returns their paths.
        #
        # Only files directly in the data path or below the directory of one of the lake's tables count,
        # so that other lakes and data may be in the same place. Two lakes that both have a table
        # `main.t` there share its directory, and would delete each other's files.
        #
        # The time must be long enough ago that no writer still works on its files. The default is
        # the age in the option `delete_older_than`, or `DEFAULT_FILE_AGE`.
        def delete_orphaned_files(older_than : Time? = nil, dry_run : Bool = false) : Array(String)
          return [] of String unless compactable?(options)
          limit = older_than || deletion_limit
          started = Time.utc
          # List first, so that files committed in between are known.
          files = @storage.list.select(/\.(parquet|puffin)\z/) + @storage.temporary_files
          return [] of String if files.empty?
          known = @backend.read do |conn|
            conn.query("SELECT path, path_is_relative FROM ducklake_files_scheduled_for_deletion").each_with_object(live_files(conn)) do |row, files|
              files << @storage.resolve(SQL.str(row[0]), SQL.bool(row[1]))
            end
          end
          orphans = files.select do |path|
            known.near?(path) && !known.named?(path) && Leftovers.old?(@storage.store, @storage.key(path), limit, started) && !known.includes?(path)
          end
          orphans.each { |path| @storage.delete(path) } unless dry_run
          orphans
        end

        # Does all upkeep in a useful order, with the settings in the options of the catalog:
        # flushes inlined data, removes old snapshots if `expire_older_than` is set, joins and
        # rewrites files, and deletes old and unknown files.
        def checkpoint(pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : Nil
          flush_inlined_data(pool: pool)
          expire_snapshots if age_option("expire_older_than")
          merge_adjacent_files(pool: pool)
          rewrite_data_files(pool: pool)
          cleanup_old_files
          delete_orphaned_files
        end

        # An age that is set. DuckDB takes an empty one as none.
        private def age_option(name : String) : String?
          options[name]?.presence
        end

        private def deletion_limit : Time
          age_option("delete_older_than").try { |age| SQL.ago(age) } || Time.utc - DEFAULT_FILE_AGE
        end

        private def compactable?(options : Hash(String, String)) : Bool
          (options["auto_compact"]? || "true").downcase == "true"
        end

        # Full paths of the files of every table.
        private def live_files(conn : Connection) : KnownFiles
          bases = {} of Int64 => String
          conn.query("SELECT t.table_id, t.schema_id, t.table_name, t.table_uuid, t.path, t.path_is_relative, t.begin_snapshot, s.path, s.path_is_relative FROM ducklake_table t JOIN ducklake_schema s ON s.schema_id = t.schema_id").each do |row|
            bases[SQL.int(row[0])] = TableState.table_info(row, @storage).path
          end
          known = KnownFiles.new(@storage, bases.values)
          {"ducklake_data_file", "ducklake_delete_file"}.each do |table|
            conn.query("SELECT table_id, path, path_is_relative FROM #{table}").each do |row|
              known << @storage.resolve(SQL.str(row[1]), SQL.bool(row[2]), bases[SQL.int(row[0])]? || @storage.data_path)
            end
          end
          known
        end

        private def compact(schema : String?, table : String?, pool : Arrow::MemoryPool, & : Compactor -> CompactionResult?) : CompactionResult
          raise ArgumentError.new("Give the schema of the table") if table && schema.nil?
          tables = @backend.read do |conn|
            id = latest(conn).snapshot_id
            schemas = schema ? [find_schema(conn, schema, id)] : find_schemas(conn, id)
            next [find_table(conn, schemas[0], table, id)] if table
            schemas.flat_map { |entry| find_tables(conn, entry, id) }
          end
          tables = @backend.read { |conn| tables.select { |info| compactable?(options(conn, info.schema_id, info.table_id)) } }
          processed = created = 0
          last : Int64? = nil
          tables.each do |info|
            result = retry_conflicts { yield Compactor.new(self, info.table_id, pool) }
            next unless result
            last = result.snapshot_id
            processed += result.files_processed
            created += result.files_created
          rescue ex : NotFoundError
            # The table was dropped meanwhile.
            raise ex if table
          end
          # After a commit nothing may fail any more.
          CompactionResult.new(last || current_snapshot_id, processed, created)
        end
      end

      # :nodoc:
      #
      # Files that must not be deleted. Links, file systems that ignore case and other schemes can give
      # one file several paths.
      private class KnownFiles
        # `directories` are those of the tables.
        def initialize(@storage : Storage, directories : Array(String) = [] of String)
          @paths = Hash(String, String).new
          @directories = Set(String).new
          @directories << directory(@storage.data_path)
          @tables = Set(String).new
          directories.each { |path| @tables << directory(path) }
        end

        def <<(path : String) : self
          @paths[name(path)] = path
          self
        end

        # Returns `true` if the file is where the lake keeps its files.
        def near?(path : String) : Bool
          folder = ::File.dirname(name(path))
          return true if @directories.includes?(folder)
          loop do
            return true if @tables.includes?(folder)
            parent = ::File.dirname(folder)
            return false if parent == folder
            folder = parent
          end
        end

        # Returns `true` if a known file has this path. Unlike `#includes?` this does not look at any file.
        def named?(path : String) : Bool
          @paths.has_key?(name(path))
        end

        def includes?(path : String) : Bool
          return true if named?(path)
          found, lost = files
          return true if lost.includes?(::File.basename(path))
          info = @storage.local_info(path) || return false
          found[{info.size, info.modification_time}]?.try(&.any?(&.same_file?(info))) || false
        end

        # The files behind the paths, by size and time, and the names of those that are nowhere to be
        # found. One of them may be known by a path that is valid elsewhere.
        private getter files : {Hash({Int64, Time}, Array(::File::Info)), Set(String)} do
          found = Hash({Int64, Time}, Array(::File::Info)).new
          lost = Set(String).new
          @paths.each_value do |path|
            if info = @storage.local_info(path)
              (found[{info.size, info.modification_time}] ||= [] of ::File::Info) << info
            elsif @storage.local? || !@storage.key?(path)
              lost << ::File.basename(path)
            end
          end
          {found, lost}
        end

        private def directory(path : String) : String
          path.empty? ? name(".") : name(path).rstrip('/').presence || "/"
        end

        # The same for paths that differ only in how they are written.
        private def name(path : String) : String
          normal = Storage.normal_path(path)
          scheme, separator, rest = normal.partition(":/")
          separator.empty? || scheme.includes?('/') ? normal : "/#{rest.lchop('/')}".partition('?')[0]
        end
      end

      # :nodoc:
      #
      # Returns the time that was `age` ago, such as `7 days` or `1 month 12 hours`. A negative age, such as
      # that of `3 days ago`, would mean that everything is too old.
      def self.ago(age : String, now : Time = Time.utc) : Time
        span = Text.parse?(age, Arrow::DataType.interval).as?(Arrow::IntervalMonthDayNano) || raise ArgumentError.new("Invalid interval #{age.inspect}")
        time = begin
          now.shift(years: 0, months: -span.months, days: -span.days, nanoseconds: 0_i64 - span.nanoseconds)
        rescue OverflowError | ArgumentError
          raise ArgumentError.new("Invalid interval #{age.inspect}, which reaches back too far")
        end
        raise ArgumentError.new("The age #{age.inspect} is negative") if time > now
        time
      end

      # :nodoc:
      #
      # Removes what only expired snapshots used.
      class Expiry
        # Remaining snapshots with removed ones between them.
        @gaps = [] of {Int64, Int64}

        def initialize(@catalog : Catalog, @conn : Connection)
        end

        def run(snapshots : Array(Int64)) : Nil
          DataFiles.remove(@conn, "ducklake_snapshot", "snapshot_id", snapshots)
          tables = @conn.query("SELECT table_id, begin_snapshot, end_snapshot FROM ducklake_table").group_by { |row| SQL.int(row[0]) }
          remaining = @conn.query("SELECT snapshot_id FROM ducklake_snapshot ORDER BY snapshot_id").map { |row| SQL.int(row[0]) }
          @gaps = [{-1_i64, remaining.first}]
          remaining.each_cons_pair { |a, b| @gaps << {a, b} if b > a + 1 }
          dropped = tables.compact_map { |id, rows| id if rows.all? { |row| unused?(remaining, SQL.int(row[1]), SQL.int?(row[2])) } }
          remove_files(dropped)
          dropped.each { |id| remove_table(id) }
          remove_entries
          @catalog.inlined_columns.tap do |_, first, last|
            @conn.query("SELECT table_name FROM ducklake_inlined_data_tables").each { |row| @conn.exec("DELETE FROM #{SQL.quote(SQL.str(row[0]))} WHERE #{unused(first, last)}") }
          end
        end

        private def unused?(remaining : Array(Int64), first : Int64, last : Int64?) : Bool
          return false unless last
          next_one = remaining.bsearch { |id| id >= first }
          next_one.nil? || next_one >= last
        end

        # Most gaps between snapshots in a condition.
        private MAX_GAPS = 200

        # Condition for rows that no snapshot can see: they came and went in a gap between two of the
        # remaining ones, or before the first. Looking for a snapshot of each row instead takes PostgreSQL
        # long, since it finds all those that were just deleted.
        private def unused(first : String = "begin_snapshot", last : String = "end_snapshot") : String
          gaps = @gaps
          if gaps.size > MAX_GAPS
            return "#{last} IS NOT NULL AND NOT EXISTS (SELECT 1 FROM ducklake_snapshot s WHERE s.snapshot_id >= #{first} AND s.snapshot_id < #{last})"
          end
          conditions = gaps.map { |from, to| "(#{first} > #{from} AND #{last} <= #{to})" }
          "#{last} IS NOT NULL AND (#{first} >= #{last} OR #{conditions.join(" OR ")})"
        end

        private def remove_files(dropped : Array(Int64)) : Nil
          dropped_condition = dropped.empty? ? "" : " OR table_id IN (#{dropped.join(", ")})"
          storage = @catalog.storage
          bases = Hash(Int64, String).new do |cache, id|
            row = @conn.query_one?(<<-SQL, [id] of Value)
              SELECT t.table_id, t.schema_id, t.table_name, t.table_uuid, t.path, t.path_is_relative, t.begin_snapshot, s.path, s.path_is_relative
              FROM ducklake_table t JOIN ducklake_schema s ON s.schema_id = t.schema_id WHERE t.table_id = ? LIMIT 1
              SQL
            cache[id] = row ? TableState.table_info(row, storage).path : storage.data_path
          end
          removed = remove_files("ducklake_data_file", "data_file_id", "(#{unused})#{dropped_condition}", bases)
          DataFiles.remove_details(@conn, removed)
          remove_files("ducklake_delete_file", "delete_file_id", "(#{unused})#{dropped_condition} OR NOT EXISTS (SELECT 1 FROM ducklake_data_file d WHERE d.data_file_id = ducklake_delete_file.data_file_id)", bases)
        end

        private def remove_files(table : String, key : String, condition : String, bases : Hash(Int64, String)) : Array(Int64)
          now = SQL.time_text(Time.utc)
          rows = @conn.query("SELECT #{key}, table_id, path, path_is_relative FROM #{table} WHERE #{condition}").map do |row|
            path, relative = @catalog.storage.relative(@catalog.storage.resolve(SQL.str(row[2]), SQL.bool(row[3]), bases[SQL.int(row[1])]))
            [row[0], path, relative, now] of Value
          end
          @conn.insert("ducklake_files_scheduled_for_deletion", ["data_file_id", "path", "path_is_relative", "schedule_start"], rows)
          rows.map { |row| SQL.int(row[0]) }.tap { |ids| DataFiles.remove(@conn, table, key, ids) }
        end

        private def remove_table(id : Int64) : Nil
          names = @conn.query("SELECT table_name FROM ducklake_inlined_data_tables WHERE table_id = ?", [id] of Value).map { |row| SQL.str(row[0]) }
          names << "ducklake_inlined_delete_#{id}"
          names.each { |name| @conn.exec("DROP TABLE IF EXISTS #{SQL.quote(name)}") }
          %w(ducklake_table ducklake_table_stats ducklake_table_column_stats ducklake_partition_info ducklake_partition_column ducklake_column ducklake_column_tag
            ducklake_sort_info ducklake_sort_expression ducklake_schema_versions ducklake_inlined_data_tables ducklake_column_mapping).each do |table|
            @conn.exec("DELETE FROM #{table} WHERE table_id = ?", [id] of Value)
          end
          @conn.exec("DELETE FROM ducklake_metadata WHERE scope = 'table' AND scope_id = ?", [id] of Value)
        end

        private def remove_entries : Nil
          %w(ducklake_schema ducklake_view ducklake_view_column_tag ducklake_tag ducklake_macro).each do |table|
            @conn.exec("DELETE FROM #{table} WHERE #{unused}") if table != "ducklake_view_column_tag" || @conn.table_exists?(table)
          end
          @conn.exec("DELETE FROM ducklake_metadata WHERE scope = 'schema' AND NOT EXISTS (SELECT 1 FROM ducklake_schema s WHERE s.schema_id = scope_id)")
          %w(ducklake_macro_impl ducklake_macro_parameters).each do |table|
            @conn.exec("DELETE FROM #{table} WHERE NOT EXISTS (SELECT 1 FROM ducklake_macro m WHERE m.macro_id = #{table}.macro_id)")
          end
          @conn.exec("DELETE FROM ducklake_name_mapping WHERE NOT EXISTS (SELECT 1 FROM ducklake_column_mapping m WHERE m.mapping_id = ducklake_name_mapping.mapping_id)")
        end
      end
    end
  end
end
