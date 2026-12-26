module Arrow
  module DuckLake
    module SQL
      # A DuckLake catalog in an SQL database, readable and writable by DuckDB's `ducklake`
      # extension at the same time.
      #
      # ```
      # require "arrow-ducklake/sqlite"
      #
      # lake = Arrow::DuckLake.open_sqlite("lake.sqlite", data_path: "lake/")
      # schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64)])
      # table = lake.create_table("main", "events", schema)
      # table.append([batch])
      # table.read_batches.sum(&.row_count)
      # ```
      class Catalog
        include Arrow::Dataset::Catalog

        # Times that a change is redone after a conflict with another writer.
        DEFAULT_RETRIES = 10

        getter backend : Backend
        # Object store and data path of the lake.
        getter storage : Storage
        # Version of the DuckLake specification that the catalog follows.
        getter version : String
        # Shared cache of Parquet footers for scans.
        getter parquet_meta_cache : Arrow::Dataset::ParquetMetaCache
        # Most rows per commit that stay in the catalog database, if it overrides the options in the catalog.
        getter data_inlining_row_limit : Int64?
        getter max_retries : Int32
        # :nodoc:
        getter footers : FooterCache
        # :nodoc:
        getter file_cache : FileCache
        @encrypted : Bool
        @author : String?
        @message : String?
        @extra_info : String?

        # :nodoc:
        def initialize(@backend, @storage, @version, @encrypted, @data_inlining_row_limit, @max_retries)
          @parquet_meta_cache = Arrow::Dataset::ParquetMetaCache.new
          @footers = FooterCache.new(@storage, @parquet_meta_cache)
          @file_cache = FileCache.new
          @storage.encrypts = @encrypted
        end

        protected def initialize(other : Catalog, @author, @message, @extra_info)
          @backend = other.backend
          @storage = other.storage
          @version = other.version
          @encrypted = other.encrypted?
          @data_inlining_row_limit = other.data_inlining_row_limit
          @max_retries = other.max_retries
          @parquet_meta_cache = other.parquet_meta_cache
          @footers = other.footers
          @file_cache = other.file_cache
        end

        # Opens the catalog in the database of `backend`.
        #
        # - `data_path`: where the files are; needed to create a catalog, and otherwise taken from it.
        # - `store`: object store of the files, by default the local file system.
        # - `override_data_path`: allow a `data_path` other than that of the catalog, for a lake whose
        #   files were moved. The catalog keeps its own.
        # - `store_root`: what precedes the keys of `store` in paths of the catalog, such as
        #   `s3://bucket/`. By default it is taken from a `data_path` with a scheme.
        # - `create`: create the catalog if the database has none.
        # - `migrate`: upgrade a catalog of an older version, after which older clients cannot open it.
        # - `encrypted`: encrypt the data files of a new catalog, like DuckDB's `ENCRYPTED`. Every file
        #   has a key of its own in the catalog database, so who can read that can read all.
        #   Rows that stay in the catalog database are not encrypted. An existing catalog keeps its setting.
        # - `data_inlining_row_limit`: overrides the option of the same name; 0 writes every row to files.
        # - `max_retries`: how often a change is redone when another writer was faster.
        def self.open(
          backend : Backend,
          data_path : String? = nil,
          store : ::ObjectStore? = nil,
          store_root : String? = nil,
          create : Bool = true,
          migrate : Bool = false,
          data_inlining_row_limit : Int? = nil,
          max_retries : Int32 = DEFAULT_RETRIES,
          override_data_path : Bool = false,
          encrypted : Bool = false,
        ) : Catalog
          version, stored_path, encrypts = prepare(backend, data_path, create, migrate, encrypted)
          unless override_data_path || data_path.nil? || stored_path.empty? || Storage.same_path?(data_path, stored_path)
            raise ArgumentError.new("The data path #{data_path.inspect} is not that of the catalog, #{stored_path.inspect}, where other clients look for the files. Leave it out, or give override_data_path: true if the files were moved")
          end
          storage = Storage.new(store || ::ObjectStore::LocalObjectStore.new, data_path || stored_path, store_root)
          new(backend, storage, version, encrypts, data_inlining_row_limit.try(&.to_i64), max_retries)
        end

        private def self.prepare(backend : Backend, data_path : String?, create : Bool, migrate : Bool, encrypted : Bool) : {String, String, Bool}
          found = backend.read { |conn| conn.table_exists?("ducklake_metadata") ? metadata(conn) : nil }
          unless found
            raise NotFoundError.new("The #{backend.name} database has no DuckLake catalog") unless create
            path = data_path || raise ArgumentError.new("A new DuckLake catalog needs a data_path")
            path = path.lchop("file://")
            path = "#{path}/" unless path.empty? || path.ends_with?('/')
            found = backend.write do |conn|
              Layout.create(backend, conn, path, encrypted) unless conn.table_exists?("ducklake_metadata")
              metadata(conn)
            end
          end
          version = found[0]
          return found if version == Layout::VERSION || (version == "1.0" && !migrate)
          unless Layout::CURRENT_VERSIONS.includes?(version) || Layout::OLD_VERSIONS.includes?(version)
            raise Arrow::UnsupportedError.new("DuckLake catalog version #{version.inspect} is not supported; versions up to #{Layout::VERSION} are")
          end
          unless migrate
            raise Arrow::UnsupportedError.new("DuckLake catalog version #{version.inspect} is too old. Open it with migrate: true to upgrade it to #{Layout::VERSION}; older clients cannot read it afterwards")
          end
          backend.write do |conn|
            Layout.migrate(backend, conn, metadata(conn)[0])
            metadata(conn)
          end
        end

        private def self.metadata(conn : Connection) : {String, String, Bool}
          values = {} of String => String
          # version 0.1 has no scopes
          scoped = conn.column_names("ducklake_metadata").includes?("scope")
          conn.query("SELECT \"key\", \"value\" FROM ducklake_metadata#{" WHERE scope IS NULL" if scoped}").each { |row| values[SQL.str(row[0])] = SQL.str(row[1]) }
          version = values["version"]? || raise DuckLakeError.new("Corrupt DuckLake catalog: it has no version")
          {version, values["data_path"]? || "", values["encrypted"]? == "true"}
        end

        # Returns this catalog with details that its commits record in the snapshot.
        #
        # ```
        # lake.with(author: "loader", message: "Daily import").table("main", "events").append([batch])
        # ```
        def with(author : String? = nil, message : String? = nil, extra_info : String? = nil) : Catalog
          Catalog.new(self, author, message, extra_info)
        end

        # Returns `true` if new data files of the lake are encrypted. Their keys are in the catalog database.
        def encrypted? : Bool
          @encrypted
        end

        # Closes the connections to the catalog database.
        def close : Nil
          @backend.close
        end

        # Does nothing, since every operation reads the current state.
        def reload : Nil
        end

        # Object store with the files of the lake.
        def data_store : ::ObjectStore
          @storage.store
        end

        # Returns the newest snapshot, with what it changed.
        def current_snapshot : SnapshotInfo
          row = @backend.read(&.query_one?("#{SNAPSHOT_DETAILS} ORDER BY s.snapshot_id DESC LIMIT 1"))
          row ? snapshot(row) : raise DuckLakeError.new("Corrupt DuckLake catalog: it has no snapshots")
        end

        def current_snapshot_id : Int64
          @backend.read { |conn| latest(conn) }.snapshot_id
        end

        # Returns all snapshots that did not expire, oldest first, with what they changed.
        def snapshots : Array(SnapshotInfo)
          @backend.read do |conn|
            conn.query("#{SNAPSHOT_DETAILS} ORDER BY s.snapshot_id").map { |row| snapshot(row) }
          end
        end

        private SNAPSHOT_DETAILS = <<-SQL
          SELECT s.snapshot_id, s.snapshot_time, s.schema_version, s.next_catalog_id, s.next_file_id,
            c.changes_made, c.author, c.commit_message, c.commit_extra_info
          FROM ducklake_snapshot s LEFT JOIN ducklake_snapshot_changes c ON c.snapshot_id = s.snapshot_id
          SQL
        private SNAPSHOT_COLUMNS = "snapshot_id, snapshot_time, schema_version, next_catalog_id, next_file_id"

        # :nodoc:
        def latest(conn : Connection) : SnapshotInfo
          row = conn.query_one?("SELECT #{SNAPSHOT_COLUMNS} FROM ducklake_snapshot ORDER BY snapshot_id DESC LIMIT 1")
          raise DuckLakeError.new("Corrupt DuckLake catalog: it has no snapshots") unless row
          snapshot(row)
        end

        # :nodoc:
        def snapshot(conn : Connection, id : Int64?) : SnapshotInfo
          return latest(conn) unless id
          row = conn.query_one?("SELECT #{SNAPSHOT_COLUMNS} FROM ducklake_snapshot WHERE snapshot_id = ?", [id] of Value)
          row ? snapshot(row) : raise NotFoundError.new("DuckLake snapshot #{id} does not exist")
        end

        private def snapshot(row : Row) : SnapshotInfo
          Catalog.snapshot(row)
        end

        # :nodoc:
        def self.snapshot(row : Row) : SnapshotInfo
          SnapshotInfo.new(SQL.size(row[0]), SQL.time(row[1]), SQL.size(row[2]), SQL.size(row[3]), SQL.size(row[4]),
            SQL.str?(row[5]?), SQL.str?(row[6]?), SQL.str?(row[7]?), SQL.str?(row[8]?))
        end

        # Returns the newest snapshot that was committed at or before `time`.
        def snapshot_as_of(time : Time) : SnapshotInfo
          @backend.read do |conn|
            before = Int64::MAX
            loop do
              rows = conn.query("SELECT #{SNAPSHOT_COLUMNS} FROM ducklake_snapshot WHERE snapshot_id < ? ORDER BY snapshot_id DESC LIMIT 1000", [before] of Value)
              raise NotFoundError.new("No DuckLake snapshot found at or before #{time}") if rows.empty?
              found = rows.find { |row| SQL.time(row[1]) <= time }
              break snapshot(found) if found
              before = SQL.int(rows.last[0])
            end
          end
        end

        # :nodoc:
        #
        # Runs the block in the write transaction of the database and commits what it changed as a
        # new snapshot, whose identifier it returns. If nothing changed it returns the current one.
        #
        # `claims` are checked against all commits since `base`.
        def commit(base : SnapshotInfo? = nil, claims : Array(Claims) = [] of Claims, & : Commit ->) : Int64
          @backend.write do |conn|
            check_version(conn)
            latest = latest(conn)
            commit = Commit.new(self, conn, latest)
            if base && latest.snapshot_id != base.snapshot_id
              raise ConflictError.new("DuckLake snapshot #{base.snapshot_id} is newer than the catalog") if latest.snapshot_id < base.snapshot_id
              changes = Changes.new
              conn.query("SELECT changes_made FROM ducklake_snapshot_changes WHERE snapshot_id > ?", [base.snapshot_id] of Value).each do |row|
                SQL.str?(row[0]).try { |text| changes.parse(text) }
              end
              claims.each(&.check(conn, base, changes))
              commit.others = changes
            end
            yield commit
            commit.finish_definitions
            next latest.snapshot_id if commit.changes.empty?
            if @message.nil? && option(conn, "require_commit_message") == "true"
              raise DuckLakeError.new("This DuckLake catalog requires a commit message: use Catalog#with(message: ...)")
            end
            commit.close(@author, @message, @extra_info)
            commit.snapshot_id
          end
        end

        # :nodoc:
        class Rollback < Exception
        end

        # :nodoc:
        #
        # Returns the value of the block, which sees the catalog as its changes would make it. None
        # of them are kept.
        def simulate(& : Commit -> T) : T forall T
          result : T | Unset = Unset.new
          begin
            @backend.write_transaction do |conn|
              check_version(conn)
              result = yield Commit.new(self, conn, latest(conn))
              raise Rollback.new
            end
          rescue Rollback
          end
          result.as(T)
        end

        # A migration by another client changes the tables this one writes to.
        private def check_version(conn : Connection) : Nil
          version = option(conn, "version")
          raise ConflictError.new("The DuckLake catalog changed from version #{@version} to #{version}; open it again") unless version == @version
        end

        private def option(conn : Connection, name : String) : String?
          conn.query_one?("SELECT \"value\" FROM ducklake_metadata WHERE \"key\" = ? AND scope IS NULL", [name] of Value).try { |row| SQL.str?(row[0]) }
        end

        # Returns the options that apply to a table, a schema, or the whole lake.
        def options(schema_name : String? = nil, table_name : String? = nil) : Hash(String, String)
          @backend.read do |conn|
            schema_id, table_id = scope(conn, schema_name, table_name)
            options(conn, schema_id, table_id)
          end
        end

        private def options(conn : Connection, schema_id : Int64?, table_id : Int64?) : Hash(String, String)
          levels = Array(Hash(String, String)).new(3) { {} of String => String }
          conn.query("SELECT \"key\", \"value\", scope, scope_id FROM ducklake_metadata").each do |row|
            level = case SQL.str?(row[2])
                    when nil      then 0
                    when "schema" then schema_id == row[3] ? 1 : next
                    when "table"  then table_id == row[3] ? 2 : next
                    else               next
                    end
            levels[level][SQL.str(row[0])] = SQL.str(row[1])
          end
          levels[0].reject!("version", "created_by", "data_path", "encrypted")
          levels[0].merge(levels[1]).merge(levels[2])
        end

        # :nodoc:
        def settings(conn : Connection, info : TableInfo) : Settings
          values = options(conn, info.schema_id, info.table_id)
          skipped = (values["skip_stats_columns"]? || "").split(',').compact_map(&.strip.to_i64?).to_set
          Settings.new(values, skipped, @data_inlining_row_limit)
        end

        # Names of the options that DuckLake defines.
        OPTIONS = {
          "auto_compact", "data_inlining_row_limit", "delete_older_than", "expire_older_than", "hive_file_pattern",
          "parquet_compression", "parquet_compression_level", "parquet_row_group_size", "parquet_row_group_size_bytes",
          "parquet_version", "per_thread_output", "require_commit_message", "rewrite_delete_threshold",
          "skip_stats_columns", "sort_on_insert", "target_file_size", "write_deletion_vectors",
        }

        # Sets an option for the whole lake, a schema or a table. DuckDB follows it too.
        #
        # `skip_stats_columns` takes column names separated by commas.
        def set_option(name : String, value : String | Int | Float | Bool, schema : String? = nil, table : String? = nil) : Nil
          raise ArgumentError.new("Unknown DuckLake option #{name.inspect}") unless OPTIONS.includes?(name)
          raise ArgumentError.new("Option #{name.inspect} can only be set for the whole lake") if (schema || table) && name.in?("expire_older_than", "delete_older_than")
          raise ArgumentError.new("Option #{name.inspect} can only be set for a table") if table.nil? && name == "skip_stats_columns"
          text = check_option(name, value.to_s)
          @backend.write do |conn|
            check_version(conn)
            schema_id, table_id = scope(conn, table ? schema || "main" : schema, table)
            text = columns_option(conn, table_id.not_nil!, text) if name == "skip_stats_columns"
            scope = table_id ? "table" : (schema_id ? "schema" : nil)
            condition = scope ? "scope = ? AND scope_id = ?" : "scope IS NULL"
            args = [name] of Value
            args << scope << (table_id || schema_id) if scope
            conn.exec("DELETE FROM ducklake_metadata WHERE \"key\" = ? AND #{condition}", args)
            conn.insert("ducklake_metadata", ["key", "value", "scope", "scope_id"], [[name, text, scope, scope ? table_id || schema_id : nil] of Value])
          end
        end

        private def check_option(name : String, value : String) : String
          valid = case name
                  when "data_inlining_row_limit", "target_file_size"            then value.to_u64?
                  when "parquet_row_group_size", "parquet_row_group_size_bytes" then value.to_u64?.try(&.> 0)
                  when "parquet_compression_level"                              then value.to_i64?.try { |level| Settings::LEVELS.includes?(level) }
                  when "delete_older_than", "expire_older_than"                 then value.empty? || SQL.ago(value)
                  when "parquet_version"                                        then return "V#{value.lchop('V')}" if value.lchop('V').in?("1", "2")
                  when "parquet_compression"
                    value = value.downcase
                    value.in?("uncompressed", "snappy", "gzip", "zstd", "brotli", "lz4", "lz4_raw")
                  when "rewrite_delete_threshold" then value.to_f64?.try { |number| 0 <= number <= 1 }
                  when "auto_compact", "hive_file_pattern", "per_thread_output", "require_commit_message", "sort_on_insert", "write_deletion_vectors"
                    value.in?("true", "false")
                  else true
                  end
          raise ArgumentError.new("Invalid value #{value.inspect} for DuckLake option #{name.inspect}") unless valid
          value
        end

        private def columns_option(conn : Connection, table_id : Int64, names : String) : String
          state = TableState.load(conn, @storage, latest(conn), table_id).not_nil!
          names.split(',').map(&.strip).reject(&.empty?).map { |name| state.column(name).column_id }.join(',')
        end

        private def scope(conn : Connection, schema_name : String?, table_name : String?) : {Int64?, Int64?}
          return {nil, nil} unless schema_name || table_name
          snapshot = latest(conn).snapshot_id
          schema = find_schema(conn, schema_name || "main", snapshot)
          table = table_name.try { |name| find_table(conn, schema, name, snapshot) }
          {schema.schema_id, table.try(&.table_id)}
        end

        # :nodoc:
        def find_schemas(conn : Connection, snapshot_id : Int64) : Array(SchemaInfo)
          parent = @version == "1.0" ? "NULL" : "parent_schema_id"
          rows = conn.query(<<-SQL, [snapshot_id, snapshot_id] of Value)
            SELECT schema_id, schema_name, schema_uuid, path, path_is_relative, begin_snapshot, #{parent} FROM ducklake_schema
            WHERE begin_snapshot <= ? AND (end_snapshot IS NULL OR end_snapshot > ?) ORDER BY schema_id
            SQL
          by_id = rows.to_h { |row| {SQL.int(row[0]), row} }
          rows.map do |row|
            names = [SQL.str(row[1])]
            above = SQL.int?(row[6])
            while above
              container = by_id[above]?
              raise DuckLakeError.new("Corrupt DuckLake catalog: schema #{row[0]} has no parent schema") if container.nil? || names.size > by_id.size
              names.unshift(SQL.str(container[1]))
              above = SQL.int?(container[6])
            end
            SchemaInfo.new(SQL.int(row[0]), names, SQL.str(row[2]), @storage.resolve(SQL.str?(row[3]) || "", SQL.bool(row[4], true)), SQL.int(row[5]), SQL.int?(row[6]))
          end
        end

        # :nodoc:
        def find_schema?(conn : Connection, name : String, snapshot_id : Int64) : SchemaInfo?
          schemas = find_schemas(conn, snapshot_id)
          exact = schemas.select { |schema| schema.name == name }
          return SQL.named(schemas, name) || schemas.find { |schema| schema.quoted_name == name } if exact.empty?
          return exact.first if exact.size == 1
          raise ArgumentError.new("DuckLake schema #{name} is ambiguous; use one of #{exact.join(", ", &.quoted_name)}")
        end

        # :nodoc:
        def find_schema(conn : Connection, name : String, snapshot_id : Int64) : SchemaInfo
          find_schema?(conn, name, snapshot_id) || raise NotFoundError.new("DuckLake schema #{name.inspect} not found at snapshot #{snapshot_id}")
        end

        # :nodoc:
        def find_tables(conn : Connection, schema : SchemaInfo, snapshot_id : Int64) : Array(TableInfo)
          conn.query(<<-SQL, [schema.schema_id, snapshot_id, snapshot_id] of Value).map do |row|
            SELECT table_id, table_name, table_uuid, path, path_is_relative, begin_snapshot FROM ducklake_table
            WHERE schema_id = ? AND begin_snapshot <= ? AND (end_snapshot IS NULL OR end_snapshot > ?) ORDER BY table_id
            SQL
            TableInfo.new(SQL.int(row[0]), schema.schema_id, SQL.str(row[1]), SQL.str(row[2]), @storage.resolve(SQL.str?(row[3]) || "", SQL.bool(row[4], true), schema.path), SQL.int(row[5]))
          end
        end

        # :nodoc:
        def find_table(conn : Connection, schema : SchemaInfo, name : String, snapshot_id : Int64) : TableInfo
          SQL.named(find_tables(conn, schema, snapshot_id), name) || raise missing_table(conn, schema, name, snapshot_id)
        end

        # Views share their names with tables, but only SQL engines can read them.
        private def missing_table(conn : Connection, schema : SchemaInfo, name : String, snapshot_id : Int64) : NotFoundError
          view = SQL.named(find_views(conn, schema, snapshot_id), name)
          return NotFoundError.new("DuckLake table #{schema.name}.#{name} not found at snapshot #{snapshot_id}") unless view
          NotFoundError.new("#{schema.name}.#{name} is a DuckLake view, not a table. Its query is #{view.dialect} SQL, which only a query engine such as DuckDB can run: #{view.sql}")
        end

        # :nodoc:
        def find_views(conn : Connection, schema : SchemaInfo, snapshot_id : Int64) : Array(ViewInfo)
          conn.query(<<-SQL, [schema.schema_id, snapshot_id, snapshot_id] of Value).map do |row|
            SELECT view_id, view_name, view_uuid, dialect, sql, column_aliases, begin_snapshot FROM ducklake_view
            WHERE schema_id = ? AND begin_snapshot <= ? AND (end_snapshot IS NULL OR end_snapshot > ?) ORDER BY view_id
            SQL
            ViewInfo.new(SQL.int(row[0]), schema.schema_id, SQL.str(row[1]), SQL.str(row[2]), SQL.str(row[3]), SQL.str(row[4]), SQL.names(SQL.str?(row[5]) || ""), SQL.int(row[6]))
          end
        end

        # Returns the schemas, at `snapshot_id` or now.
        def schemas(snapshot_id : Int64? = nil) : Array(SchemaInfo)
          @backend.read { |conn| find_schemas(conn, snapshot(conn, snapshot_id).snapshot_id) }
        end

        # Returns the schema named `name`, at `snapshot_id` or now, or `nil`.
        def schema?(name : String, snapshot_id : Int64? = nil) : SchemaInfo?
          @backend.read { |conn| find_schema?(conn, name, snapshot(conn, snapshot_id).snapshot_id) }
        end

        # Returns the names of all schemas.
        def schema_names(snapshot_id : Int64? = nil) : Array(String)
          schemas(snapshot_id).map(&.name)
        end

        # Returns the tables of a schema, at `snapshot_id` or now.
        def list_tables(schema_name : String, snapshot_id : Int64? = nil) : Array(TableInfo)
          @backend.read do |conn|
            id = snapshot(conn, snapshot_id).snapshot_id
            schema = find_schema?(conn, schema_name, id)
            schema ? find_tables(conn, schema, id) : [] of TableInfo
          end
        end

        # Returns the names of the tables of a schema.
        def table_names(schema_name : String, snapshot_id : Int64? = nil) : Array(String)
          list_tables(schema_name, snapshot_id).map(&.name)
        end

        # Returns the views of a schema, at `snapshot_id` or now.
        def list_views(schema_name : String, snapshot_id : Int64? = nil) : Array(ViewInfo)
          @backend.read do |conn|
            id = snapshot(conn, snapshot_id).snapshot_id
            schema = find_schema?(conn, schema_name, id)
            schema ? find_views(conn, schema, id) : [] of ViewInfo
          end
        end

        # Returns the macros of a schema, at `snapshot_id` or now.
        def list_macros(schema_name : String, snapshot_id : Int64? = nil) : Array(MacroInfo)
          @backend.read do |conn|
            id = snapshot(conn, snapshot_id).snapshot_id
            schema = find_schema?(conn, schema_name, id)
            next [] of MacroInfo unless schema && conn.table_exists?("ducklake_macro")
            find_macros(conn, schema, id)
          end
        end

        # :nodoc:
        def find_macros(conn : Connection, schema : SchemaInfo, snapshot_id : Int64) : Array(MacroInfo)
          conn.query(<<-SQL, [schema.schema_id, snapshot_id, snapshot_id] of Value).map do |row|
            SELECT macro_id, macro_name FROM ducklake_macro
            WHERE schema_id = ? AND begin_snapshot <= ? AND (end_snapshot IS NULL OR end_snapshot > ?) ORDER BY macro_id
            SQL
            parameters = conn.query("SELECT impl_id, parameter_name, parameter_type, default_value, default_value_type FROM ducklake_macro_parameters WHERE macro_id = ? ORDER BY impl_id, column_id", [row[0]])
            implementations = conn.query("SELECT impl_id, dialect, sql, type FROM ducklake_macro_impl WHERE macro_id = ? ORDER BY impl_id", [row[0]])
            MacroInfo.new(SQL.int(row[0]), schema.schema_id, SQL.str(row[1]), implementations.any? { |impl| SQL.str?(impl[3]) == "table" }, implementations.map do |impl|
              own = parameters.select { |parameter| parameter[0] == impl[0] }
              MacroImplementation.new(SQL.str(impl[2]), SQL.str(impl[1]), own.map { |p| MacroParameter.new(SQL.str(p[1]), SQL.str?(p[2]), SQL.str?(p[3]), SQL.str?(p[4])) })
            end)
          end
        end

        # Returns a handle to a table, or `nil` if it does not exist.
        def table?(schema_name : String, table_name : String) : Table?
          @backend.read do |conn|
            id = latest(conn).snapshot_id
            next nil unless schema = find_schema?(conn, schema_name, id)
            SQL.named(find_tables(conn, schema, id), table_name).try { |info| Table.new(self, schema.name, info.name, info.table_id) }
          end
        end

        # Returns a handle to a table.
        def table(schema_name : String, table_name : String) : Table
          @backend.read { |conn| table(conn, schema_name, table_name, latest(conn).snapshot_id) }
        end

        private def table(conn : Connection, schema_name : String, table_name : String, snapshot_id : Int64) : Table
          schema = find_schema?(conn, schema_name, snapshot_id) || raise NotFoundError.new("DuckLake table #{schema_name}.#{table_name} not found")
          info = find_table(conn, schema, table_name, snapshot_id)
          Table.new(self, schema.name, info.name, info.table_id)
        end

        # Returns a read-only handle to a table as it was at `snapshot_id`.
        def table_at_snapshot(schema_name : String, table_name : String, snapshot_id : Int64) : Table
          @backend.read do |conn|
            snapshot(conn, snapshot_id)
            schema = find_schema(conn, schema_name, snapshot_id)
            info = find_table(conn, schema, table_name, snapshot_id)
            Table.new(self, schema.name, info.name, info.table_id, snapshot_id)
          end
        end

        # Returns a read-only handle to a table as it was at a time in Unix milliseconds.
        def table_as_of(schema_name : String, table_name : String, timestamp_ms : Int64) : Table
          table_at_snapshot(schema_name, table_name, snapshot_as_of(Time.unix_ms(timestamp_ms) + 999.microseconds).snapshot_id)
        end

        def list_namespaces : Array(Array(String))
          schemas.map(&.names)
        end

        def list_tables(namespace : Array(String)) : Array(String)
          namespace.empty? ? [] of String : table_names(namespace.join('.'))
        end

        def table_exists?(namespace : Array(String), name : String) : Bool
          !namespace.empty? && !table?(namespace.join('.'), name).nil?
        end

        def open_table(namespace : Array(String), name : String) : Table
          raise NotFoundError.new("DuckLake namespace cannot be empty") if namespace.empty?
          table(namespace.join('.'), name)
        end

        def drop_table(namespace : Array(String), name : String) : Int64
          raise NotFoundError.new("DuckLake namespace cannot be empty") if namespace.empty?
          drop_table(namespace.join('.'), name)
        end

        # :nodoc:
        def inlined_columns : {String, String, String}
          @version == "1.0" ? INLINED_COLUMNS_1_0 : INLINED_COLUMNS
        end

        # :nodoc:
        #
        # Returns the inlined data tables of a table, with the columns they were created with.
        def inlined_tables(conn : Connection, table_id : Int64, history : Array(ColumnInfo)? = nil) : Array(InlinedTable)
          tables = conn.query(<<-SQL, [table_id] of Value)
            SELECT idt.table_name, idt.schema_version, COALESCE(sv.begin_snapshot, (SELECT MIN(t.begin_snapshot) FROM ducklake_table t WHERE t.table_id = idt.table_id))
            FROM ducklake_inlined_data_tables idt
            LEFT JOIN ducklake_schema_versions sv ON sv.table_id = idt.table_id AND sv.schema_version = idt.schema_version
            WHERE idt.table_id = ? ORDER BY idt.schema_version
            SQL
          return [] of InlinedTable if tables.empty?
          history ||= TableState.columns(conn, table_id)
          tables.map { |row| InlinedTable.new(SQL.str(row[0]), SQL.int(row[1]), TableState.tree(history, SQL.int(row[2]))) }
        end

        # :nodoc:
        #
        # Reads the rows of an inlined data table that are visible at a snapshot.
        def read_inlined(conn : Connection, table : InlinedTable, snapshot_id : Int64, column_ids : Set(Int64)? = nil) : InlinedRows
          _, first, last = inlined_columns
          query_inlined(conn, table, "#{first} <= ? AND (#{last} IS NULL OR #{last} > ?)", [snapshot_id, snapshot_id] of Value, column_ids)
        end

        # :nodoc:
        def query_inlined(conn : Connection, table : InlinedTable, condition : String, args : Array(Value), column_ids : Set(Int64)? = nil) : InlinedRows
          id, first, last = inlined_columns
          columns = table.columns
          columns = columns.select { |column| column_ids.includes?(column.column_id) } if column_ids
          selected = {id, first, last}.to_a.concat(columns.map { |column| @backend.inlined_read("inlined.#{SQL.quote(column.name)}", column.type) })
          rows = conn.query("SELECT #{selected.join(", ")} FROM #{SQL.quote(table.name)} AS inlined WHERE #{condition} ORDER BY #{id}, #{first}", args)
          InlinedRows.new(table, columns, rows)
        end

        # Describes the metadata table `name` of the specification.
        def metadata_table_schema(name : String) : Arrow::Schema
          columns = Layout::TABLES[name]? || raise NotFoundError.new("Unknown DuckLake metadata table #{name.inspect}")
          columns = columns.reject { |column, _| Layout::ADDED_IN_1_1.includes?({name, column}) } if @version == "1.0"
          Arrow::Schema.new(columns.map do |column, kind|
            type = case kind
                   in .big_int?      then Arrow::DataType.int64
                   in .text?, .uuid? then Arrow::DataType.utf8_view
                   in .boolean?      then Arrow::DataType.boolean
                   in .timestamp_tz? then Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond, "UTC")
                   end
            Arrow::Field.new(column, type)
          end)
        end

        # Reads the metadata table `name` of the specification.
        def read_metadata_table(name : String, pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : Arrow::RecordBatch
          schema = metadata_table_schema(name)
          rows = @backend.read { |conn| conn.query("SELECT #{schema.column_names.join(", ") { |column| SQL.quote(column) }} FROM #{name}") }
          columns = [] of Arrow::ColumnArray
          begin
            schema.fields.each_with_index do |field, i|
              columns << ScalarBuilder.build(field.data_type, rows.map { |row| Inlined.decode(row[i], field.data_type).as(Scalar) }, pool)
            end
            Arrow::RecordBatch.new(schema, columns, rows.size)
          rescue ex
            columns.each(&.release)
            raise ex
          end
        end
      end

      # :nodoc:
      #
      # Returns the entry named `name`, preferring an exact match over one with other case.
      def self.named(entries : Array(T), name : String) : T? forall T
        entries.find { |entry| entry.name == name } || entries.find { |entry| entry.name.compare(name, case_insensitive: true) == 0 }
      end

      # :nodoc:
      #
      # Splits a comma-separated list of quoted or plain identifiers.
      def self.names(text : String) : Array(String)
        text.scan(/"((?:[^"]|"")*)"|([^,()\s]+)/).map { |match| match[1]?.try(&.gsub("\"\"", '"')) || match[2] }
      end
    end
  end
end
