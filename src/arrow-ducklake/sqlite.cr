require "sqlite3"
require "../arrow-ducklake"

module Arrow
  module DuckLake
    module SQL
      # Keeps a DuckLake catalog in a SQLite database file, as DuckDB's
      # `ATTACH 'ducklake:sqlite:metadata.sqlite'` does.
      #
      # Readers and writers in any number of processes, DuckDB included, may use the file at
      # the same time. A busy database is retried for `busy_timeout` without blocking other fibers.
      class SQLiteBackend < Backend
        # Path of the database file.
        getter path : String

        @write_lock = Sync::Mutex.new
        @pool : ConnectionPool(::SQLite3::Connection)

        # Opens the database file at `path`. Raises `NotFoundError` if it is missing, unless `create`.
        def initialize(@path : String, create : Bool = false, @busy_timeout : Time::Span = 30.seconds, @journal_mode : String? = nil)
          @pool = ConnectionPool(::SQLite3::Connection).new { connect }
          raise ArgumentError.new("A DuckLake catalog needs a database file, not #{@path.inspect}") if @path.empty? || @path.starts_with?(':')
          if ::File.exists?(@path)
            DuckLake.storing("open the catalog database #{@path.inspect}") { check_magic }
          elsif create
            DuckLake.storing("create the catalog database #{@path.inspect}") { Dir.mkdir_p(::File.dirname(@path)) }
          else
            raise NotFoundError.new("DuckLake catalog database #{@path.inspect} does not exist")
          end
          @pool.check
        end

        def name : String
          "SQLite"
        end

        def read_transaction(& : Connection ->) : Nil
          with_connection do |raw|
            retry_busy do
              transaction(raw, "BEGIN", changes: false) { yield SQLiteConnection.new(raw).as(Connection) }
            end
          end
        end

        def write_transaction(& : Connection ->) : Nil
          @write_lock.synchronize do
            with_connection do |raw|
              retry_busy do
                transaction(raw, "BEGIN IMMEDIATE") { yield SQLiteConnection.new(raw).as(Connection) }
              end
            end
          end
        end

        def ddl_type(type : ColumnKind) : String
          type.big_int? || type.boolean? ? "BIGINT" : "VARCHAR"
        end

        # SQLite integers have 64 bits, so everything else that is not an integer is text.
        def inlined_type(type : String) : String
          case type
          when "boolean", "int8", "int16", "int32", "int64", "uint8", "uint16", "uint32", "null" then "BIGINT"
          when "blob", "variant"                                                                 then "BLOB"
          else                                                                                        "VARCHAR"
          end
        end

        # The driver cuts text at a NUL byte, so strings are read as blobs.
        def inlined_read(column : String, type : String) : String
          type.in?("varchar", "json", "struct", "list", "map") ? "CAST(#{column} AS BLOB)" : column
        end

        def inlined_write(value : Value, type : String) : Value
          value
        end

        def close : Nil
          @pool.close
        end

        # DuckDB files carry `DUCK` after an 8 byte checksum.
        private def check_magic : Nil
          header = Bytes.new(16)
          size = ::File.open(@path, "rb", &.read_greedy(header))
          return if size == 0 || (size == 16 && header == "SQLite format 3\0".to_slice)
          if size >= 12 && header[8, 4] == "DUCK".to_slice
            raise Location.duckdb_error(@path)
          end
          raise DuckLakeError.new("#{@path.inspect} is not a SQLite database")
        end

        private def connect : ::SQLite3::Connection
          options = ::SQLite3::Connection::Options.new(filename: @path, busy_timeout: "0", journal_mode: @journal_mode)
          ::SQLite3::Connection.new(::DB::Connection::Options.new, options)
        rescue ex : ::DB::ConnectionRefused
          raise DuckLakeError.new("Cannot open the DuckLake catalog database #{@path.inspect}", cause: ex)
        end

        # A connection is not used again if its transaction may still be open.
        private def with_connection(& : ::SQLite3::Connection -> _) : Nil
          @pool.with { |raw| yield raw }
        rescue ex : BrokenConnection
          cause = ex.cause.not_nil!
          raise cause.is_a?(::SQLite3::Exception) ? catalog_error(cause) : cause
        end

        private def transaction(raw : ::SQLite3::Connection, start : String, changes : Bool = true, &) : Nil
          begin
            raw.exec(start)
          rescue ex : ::SQLite3::Exception
            raise busy?(ex) ? ex : BrokenConnection.new(cause: ex)
          end
          begin
            yield
            commit(raw, changes)
          rescue ex
            begin
              raw.exec("ROLLBACK")
            rescue ::SQLite3::Exception
              # SQLite rolls back by itself after some errors.
              raise BrokenConnection.new(cause: ex)
            end
            raise ex
          end
        end

        # Readers can delay a commit, which stays possible once they are done.
        private def commit(raw : ::SQLite3::Connection, changes : Bool) : Nil
          retry_busy { raw.exec("COMMIT") }
        rescue ex : ConflictError
          raise ex
        rescue ex : DuckLakeError
          raise ex unless changes
          # An I/O error can come after the changes reached the disk.
          raise CommitUnknownError.new("The DuckLake catalog database #{@path.inspect} failed to commit, so the change may or may not exist: #{ex.message}", cause: ex)
        end

        # SQLITE_BUSY and SQLITE_LOCKED, with any extended code
        private def busy?(error : ::SQLite3::Exception) : Bool
          (error.code.to_i & 0xff).in?(5, 6)
        end

        private def catalog_error(error : ::SQLite3::Exception) : DuckLakeError
          DuckLakeError.new("DuckLake catalog error: #{error.message}", cause: error)
        end

        private def retry_busy(& : -> _) : Nil
          start = Time.instant
          attempt = 0
          loop do
            begin
              yield
              return
            rescue ex : ::SQLite3::Exception
              raise catalog_error(ex) unless busy?(ex)
              if start.elapsed > @busy_timeout
                raise BusyError.new("The DuckLake catalog database #{@path.inspect} stayed locked for #{@busy_timeout}", cause: ex)
              end
            end
            SQL.backoff(attempt)
            attempt += 1
          end
        end
      end

      # :nodoc:
      class SQLiteConnection < Connection
        def initialize(@raw : ::SQLite3::Connection)
        end

        def query(sql : String, args : Array(Value) = [] of Value) : Array(Row)
          rows = [] of Row
          @raw.query(sql, args: args) do |rs|
            columns = rs.column_count
            rs.each { rows << Row.new(columns) { rs.read.as(Value) } }
          end
          rows
        end

        def each(sql : String, args : Array(Int64), kinds : String, & : Row ->) : Nil
          @raw.query(sql, args: args) do |rs|
            row = Row.new(rs.column_count, nil)
            rs.each do
              row.fill { rs.read.as(Value) }
              yield row
            end
          end
        end

        def exec(sql : String, args : Array(Value) = [] of Value) : Int64
          @raw.exec(sql, args: args).rows_affected
        end

        def column_names(table : String) : Array(String)
          query("SELECT name FROM pragma_table_info(?)", [table] of Value).map { |row| SQL.str(row[0]) }
        end
      end
    end

    SQL::Location::OPENERS["sqlite"] = SQL::Location::Opener.new do |address, options|
      open_sqlite(address, **options)
    end

    # Opens the DuckLake catalog in the SQLite database file `path`, creating it if it does
    # not exist. DuckDB opens the same lake with `ATTACH 'ducklake:sqlite:<path>'`.
    #
    # ```
    # require "arrow-ducklake/sqlite"
    #
    # catalog = Arrow::DuckLake.open_sqlite("metadata.sqlite", data_path: "lake/")
    # ```
    #
    # See `SQL::Catalog.open` for the options.
    def self.open_sqlite(path : String | Path, data_path : String? = nil, create : Bool = true, journal_mode : String? = nil, busy_timeout : Time::Span = 30.seconds, **options) : SQL::Catalog
      existed = ::File.exists?(path)
      backend = SQL::SQLiteBackend.new(path.to_s, create: create, busy_timeout: busy_timeout, journal_mode: journal_mode)
      begin
        # DuckDB's default is <catalog file>.files
        data_path ||= "#{path}.files/" unless existed
        SQL::Catalog.open(backend, **options, data_path: data_path, create: create)
      rescue ex
        backend.close
        raise ex
      end
    end

    # Migrates the lake of the JSON catalog `source` to a new catalog in the SQLite database file
    # `path`, which DuckDB can open too. Snapshots, schema changes and deletes are all kept.
    #
    # ```
    # json = Arrow::DuckLake::Catalog.open(ObjectStore::LocalObjectStore.new("/data"), "lake")
    # lake = Arrow::DuckLake.migrate_to_sqlite(json, "/data/lake.sqlite")
    # ```
    #
    # See `SQL::Catalog.import` for the options and what to observe.
    def self.migrate_to_sqlite(source : Catalog, path : String | Path, journal_mode : String? = nil, busy_timeout : Time::Span = 30.seconds, **options) : SQL::Catalog
      backend = SQL::SQLiteBackend.new(path.to_s, create: true, busy_timeout: busy_timeout, journal_mode: journal_mode)
      begin
        SQL::Catalog.import(source, backend, **options)
      rescue ex
        backend.close
        raise ex
      end
    end
  end
end
