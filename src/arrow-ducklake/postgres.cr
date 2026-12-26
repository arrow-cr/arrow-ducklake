require "pg"
require "../arrow-ducklake"

module Arrow
  module DuckLake
    module SQL
      # Keeps a DuckLake catalog in a PostgreSQL database, as DuckDB's
      # `ATTACH 'ducklake:postgres:dbname=...'` does.
      class PostgresBackend < Backend
        # SQLSTATE codes after which the same transaction can succeed: serialization failure,
        # deadlock, unique violation and duplicate table (another client was faster), and lock timeout.
        private RETRY_CODES = {"40001", "40P01", "23505", "42P07", "55P03"}
        # A table of the catalog is gone, which dropping makes visible to transactions that began before.
        # The next one no longer looks for it.
        private DROPPED_CODES = {"42P01", "XX000"}

        # Most attempts for a transaction that other clients keep in the way of.
        private ATTEMPTS = 50

        # How long to wait for a lock without `busy_timeout`. If the `lock_timeout` of the server is
        # shorter, waiting is repeated until this much time has passed.
        private LOCK_PATIENCE = 30.seconds
        private LOCK_TIMEOUT  = "55P03"

        # Parameters of one statement are counted in 16 bits.
        MAX_PARAMETERS = 65_535

        getter schema : String
        @pool : ConnectionPool(::PG::Connection)

        # Connects to `conninfo`, a `postgres://` URL or a string such as `host=... dbname=...`.
        # The tables are in `schema`, which is created if `create`.
        #
        # A commit waits for other clients that have written to the catalog and not committed, for at
        # most `busy_timeout`. Without it, the `lock_timeout` of the server, the database or the user
        # counts, and 30 seconds if there is none.
        def initialize(conninfo : String, schema : String = "public", create : Bool = false, @busy_timeout : Time::Span? = nil)
          @schema = schema
          raise ArgumentError.new("busy_timeout must be at least a millisecond") if busy_timeout && busy_timeout < 1.millisecond
          info = begin
            ::PQ::ConnInfo.from_conninfo_string(conninfo)
          rescue ex : ArgumentError | KeyError
            raise ArgumentError.new("Invalid PostgreSQL connection string: #{ex.message}")
          end
          @pool = ConnectionPool(::PG::Connection).new { connect(info) }
          begin
            @pool.check
            create_schema if create && @schema != "public"
          rescue ex
            @pool.close
            raise ex
          end
        end

        private def create_schema : Nil
          write_transaction do |conn|
            next unless conn.query("SELECT 1 FROM pg_namespace WHERE nspname = ?", [@schema] of Value).empty?
            conn.exec("CREATE SCHEMA #{SQL.quote(@schema)}")
          end
        end

        def name : String
          "PostgreSQL"
        end

        def read_transaction(& : Connection ->) : Nil
          with_retry do |raw|
            transaction(raw, "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY", changes: false) { |conn| yield conn }
          end
        end

        # DuckDB inserts a snapshot in each commit, so it waits for the lock or this waits for it.
        # The transaction only sees data as of its first query, which comes after the lock.
        def write_transaction(& : Connection ->) : Nil
          with_retry do |raw|
            transaction(raw, "BEGIN ISOLATION LEVEL REPEATABLE READ") do |conn|
              lock(raw)
              yield conn
            end
          end
        end

        private def lock(raw : ::PG::Connection) : Nil
          raw.exec_all("LOCK TABLE ducklake_snapshot IN SHARE ROW EXCLUSIVE MODE")
        rescue ex : IO::Error
          raise ::DB::ConnectionLost.new(raw, cause: ex)
        rescue ex : ::PQ::PQError
          raise ex unless ex.field_message(:code) == "42P01"
          # There is no catalog yet, so only creating one can conflict.
          # That one must see the tables which another client created while this waited.
          raw.exec_all("ROLLBACK; BEGIN ISOLATION LEVEL READ COMMITTED; SELECT pg_advisory_xact_lock(4418037702126)")
        end

        def ddl_type(type : ColumnKind) : String
          case type
          in .big_int?      then "BIGINT"
          in .text?         then "VARCHAR"
          in .boolean?      then "BOOLEAN"
          in .uuid?         then "UUID"
          in .timestamp_tz? then "TIMESTAMPTZ"
          end
        end

        # PostgreSQL has no unsigned integers, shorter date ranges, and no NUL in text.
        def inlined_type(type : String) : String
          case type
          when "boolean"                            then "BOOLEAN"
          when "int8", "int16"                      then "SMALLINT"
          when "int32", "uint8", "uint16"           then "INTEGER"
          when "int64", "uint32"                    then "BIGINT"
          when "float32"                            then "REAL"
          when "float64"                            then "DOUBLE PRECISION"
          when "varchar", "json", "blob", "variant" then "BYTEA"
          when "time"                               then "TIME"
          when "timetz"                             then "TIME WITH TIME ZONE"
          when "interval"                           then "INTERVAL"
          when "uuid"                               then "UUID"
          when "null"                               then "INTEGER"
          when .starts_with?("decimal")             then type.upcase
          else                                           "VARCHAR"
          end
        end

        def inlined_read(column : String, type : String) : String
          inlined_type(type) == "BYTEA" ? column : "CAST(#{column} AS TEXT)"
        end

        def inlined_nul? : Bool
          false
        end

        def inlined_write(value : Value, type : String) : Value
          value.is_a?(String) && inlined_type(type) == "BYTEA" ? value.to_slice : value
        end

        # Before version 0.4 text was stored as text, and times as times.
        def convert_inlined(conn : Connection, table : String, types : Hash(String, String)) : Nil
          rows = conn.query("SELECT attname, format_type(atttypid, NULL) FROM pg_attribute WHERE attrelid = to_regclass(?) AND attnum > 0 AND NOT attisdropped", [SQL.quote(table)] of Value)
          changes = rows.compact_map do |row|
            name, stored = SQL.quote(SQL.str(row[0])), SQL.str(row[1])
            next unless type = types[SQL.str(row[0])]?
            case {inlined_type(type), stored}
            when {"BYTEA", "character varying"}, {"BYTEA", "text"}
              "ALTER COLUMN #{name} TYPE BYTEA USING convert_to(#{name}, 'UTF8')"
            when {"VARCHAR", _}
              next unless stored.in?("date", "numeric") || stored.starts_with?("timestamp")
              # DuckDB writes the era after the date, not at the end
              "ALTER COLUMN #{name} TYPE VARCHAR USING regexp_replace(CAST(#{name} AS TEXT), '^(\\S+)(.*) BC$', '\\1 (BC)\\2')"
            end
          end
          conn.exec("ALTER TABLE #{SQL.quote(table)} #{changes.join(", ")}") unless changes.empty?
        end

        def close : Nil
          @pool.close
        end

        private def connect(info : ::PQ::ConnInfo) : ::PG::Connection
          raw = ::PG::Connection.new(::DB::Connection::Options.new, info)
          raw.exec_all("SET search_path TO #{SQL.quote(@schema)}; SET extra_float_digits = 3; SET TimeZone = 'UTC'; SET IntervalStyle = 'postgres'; SET client_min_messages = warning")
          limit = (@busy_timeout || LOCK_PATIENCE).total_milliseconds.clamp(1, Int32::MAX).to_i
          raw.exec_all("SELECT set_config('lock_timeout', '#{limit}', false)#{" WHERE current_setting('lock_timeout') = '0'" unless @busy_timeout}")
          raw
        rescue ex : ::DB::ConnectionRefused
          # The driver wraps what went wrong, such as a refused connection, more than once.
          reason = ex
          while inner = reason.cause
            reason = inner
          end
          raise DuckLakeError.new("Cannot connect to the PostgreSQL server at #{info.host}: #{reason.message}", cause: ex)
        end

        # Runs the block with a connection, again if it was in conflict with another transaction
        # or if the connection was lost before the commit.
        private def with_retry(& : ::PG::Connection -> _) : Nil
          attempt = 0
          start = Time.instant
          loop do
            begin
              @pool.with { |raw| yield raw }
              return
            rescue ex : BrokenConnection
              cause = ex.cause
              raise cause if cause.is_a?(CommitUnknownError)
              # The server may have closed all idle connections.
              @pool.clear
              raise DuckLakeError.new("Lost the connection to PostgreSQL", cause: ex) if attempt >= 3
            rescue ex : ::PQ::PQError
              code = ex.field_message(:code)
              unless RETRY_CODES.includes?(code) || (DROPPED_CODES.includes?(code) && attempt < 3)
                raise DuckLakeError.new("DuckLake catalog error: #{ex.message} (SQLSTATE #{code})", cause: ex)
              end
              if attempt >= ATTEMPTS || (code == LOCK_TIMEOUT && start.elapsed >= (@busy_timeout || LOCK_PATIENCE))
                raise BusyError.new("Other clients of the DuckLake catalog kept interfering: #{ex.message}", cause: ex)
              end
            end
            SQL.backoff(attempt)
            attempt += 1
          end
        end

        private def transaction(raw : ::PG::Connection, start : String, changes : Bool = true, & : Connection ->) : Nil
          begin
            raw.exec_all(start)
          rescue ex : IO::Error
            raise BrokenConnection.new(cause: ex)
          end
          begin
            yield PostgresConnection.new(raw).as(Connection)
          rescue ex : ::DB::ConnectionLost
            raise BrokenConnection.new(cause: ex)
          rescue ex
            rollback(raw)
            raise ex
          end
          commit(raw, changes)
        end

        # Errors of a connection or of a server that shuts down, which a proxy can report too.
        private LOST_CODES = /\A(08|57P)/

        private def commit(raw : ::PG::Connection, changes : Bool) : Nil
          raw.exec_all("COMMIT")
        rescue ex
          # The server took nothing back unless it says so.
          raise ex if ex.is_a?(::PQ::PQError) && !ex.field_message(:code).try(&.matches?(LOST_CODES))
          raise BrokenConnection.new(cause: ex) unless changes
          unknown = CommitUnknownError.new("Lost the connection to PostgreSQL during a commit, so the change may or may not exist", cause: ex)
          raise BrokenConnection.new(cause: unknown)
        end

        private def rollback(raw : ::PG::Connection) : Nil
          raw.exec_all("ROLLBACK")
        rescue ex : ::PQ::PQError | IO::Error
          raise BrokenConnection.new(cause: ex)
        end
      end

      # :nodoc:
      class PostgresConnection < Connection
        def initialize(@raw : ::PG::Connection)
        end

        def query(sql : String, args : Array(Value) = [] of Value) : Array(Row)
          rows = [] of Row
          @raw.query(numbered(sql), args: args) do |rs|
            columns = rs.column_count
            rs.each { rows << Row.new(columns) { value(rs.read) } }
          end
          rows
        end

        def filters_files? : Bool
          true
        end

        # A binary copy has little around the values, which matters for many rows.
        def each(sql : String, args : Array(Int64), kinds : String, & : Row ->) : Nil
          rest = args.dup
          statement = numbered(sql).gsub(/\$\d+/) { rest.shift }
          row = Row.new(kinds.size, nil)
          copy = @raw.exec_copy("COPY (#{statement}) TO STDOUT (FORMAT binary)")
          reader = CopyReader.new(copy)
          begin
            while reader.next?(row, kinds)
              yield row
            end
          ensure
            # Skips the rest if the block did not want all of it. After an error of the server there is none.
            copy.close unless reader.failed?
          end
        rescue ex : IO::Error
          raise ::DB::ConnectionLost.new(@raw, cause: ex)
        end

        def exec(sql : String, args : Array(Value) = [] of Value) : Int64
          @raw.exec(numbered(sql), args: args).rows_affected
        end

        # One statement for many rows saves round trips.
        def insert(table : String, columns : Enumerable(String), rows : Array(Row)) : Nil
          return if rows.empty?
          width = rows[0].size
          prefix = "INSERT INTO #{SQL.quote(table)} (#{columns.join(", ") { |c| SQL.quote(c) }}) VALUES "
          rows.each_slice(Math.min(1000, PostgresBackend::MAX_PARAMETERS // width)) do |slice|
            sql = String.build do |io|
              io << prefix
              slice.each_index do |i|
                io << ',' if i > 0
                io << '('
                width.times do |j|
                  io << ',' if j > 0
                  io << '$' << i * width + j + 1
                end
                io << ')'
              end
            end
            @raw.exec(sql, args: slice.flatten)
          end
        end

        def column_names(table : String) : Array(String)
          query("SELECT attname FROM pg_attribute WHERE attrelid = to_regclass(?) AND attnum > 0 AND NOT attisdropped ORDER BY attnum", [SQL.quote(table)] of Value).map { |row| SQL.str(row[0]) }
        end

        # PostgreSQL numbers its placeholders. Quoted names can have a `?` too.
        private def numbered(sql : String) : String
          return sql unless sql.includes?('?')
          index = 0
          quote : Char? = nil
          String.build(sql.bytesize + 8) do |io|
            sql.each_char do |char|
              if quote
                quote = nil if char == quote
              elsif char.in?('"', '\'')
                quote = char
              elsif char == '?'
                io << '$' << (index += 1)
                next
              end
              io << char
            end
          end
        end

        private def value(value) : Value
          case value
          when Nil, Bool, Int64, Float64, String, Bytes then value
          when Int                                      then value.to_i64
          when Float32                                  then value.to_f64
          when Time                                     then SQL.time_text(value)
          when ::PG::Numeric                            then value.to_s.to_i64? || value.to_s
          else                                               value.to_s
          end
        end
      end
    end

    # :nodoc:
    #
    # Reads the binary format of `COPY`.
    class SQL::CopyReader
      private SIGNATURE = "PGCOPY\n\xff\r\n\0".to_slice
      # Flags and the size of an extension follow the signature.
      private HEADER = 19

      @buffer = Bytes.new(1024)
      # What is left of the last message.
      @frame = Bytes.empty

      # Whether the server or the connection ended the copy before its end.
      getter? failed = false

      def initialize(@copy : ::PG::CopyResult)
        frame = next_frame
        invalid unless frame.size >= HEADER && frame[0, SIGNATURE.size] == SIGNATURE
        @frame = frame + HEADER
      end

      # Reads the next row into `row`. Returns `false` if there is none.
      def next?(row : SQL::Row, kinds : String) : Bool
        @frame = next_frame if @frame.empty?
        columns = int(Int16)
        return false if columns == -1
        invalid unless columns == kinds.bytesize == row.size
        kinds.each_byte.with_index { |kind, i| row.unsafe_put(i, value(kind)) }
        true
      end

      # The server sends the header and every row in messages of their own.
      private def next_frame : Bytes
        size = @copy.remaining_row_size
        @buffer = Bytes.new(size * 2) if size > @buffer.size
        @buffer[0, size].tap { |bytes| @copy.read_fully(bytes) }
      rescue ex
        @failed = true
        raise ex
      end

      private def value(kind : UInt8) : SQL::Value
        size = int(Int32)
        return if size == -1
        invalid unless 0 <= size <= @frame.size
        bytes = @frame[0, size]
        @frame += size
        case {kind, size}
        when {'i'.ord, 8} then IO::ByteFormat::BigEndian.decode(Int64, bytes)
        when {'i'.ord, 4} then IO::ByteFormat::BigEndian.decode(Int32, bytes).to_i64
        when {'i'.ord, 2} then IO::ByteFormat::BigEndian.decode(Int16, bytes).to_i64
        when {'b'.ord, 1} then bytes[0] != 0
        when {'s'.ord, _} then String.new(bytes)
        else                   invalid
        end
      end

      private def int(type : T.class) : T forall T
        invalid if @frame.size < sizeof(T)
        IO::ByteFormat::BigEndian.decode(T, @frame).tap { @frame += sizeof(T) }
      end

      private def invalid : NoReturn
        raise DuckLakeError.new("PostgreSQL has a column of an unexpected type in the DuckLake catalog")
      end
    end

    SQL::Location::OPENERS["postgres"] = SQL::Location::Opener.new do |address, options|
      open_postgres(address, **options)
    end

    # Opens the DuckLake catalog in a PostgreSQL database, creating its tables if there are none.
    # `conninfo` is a `postgres://` URL or a string such as `host=localhost dbname=lake`.
    # DuckDB opens the same lake with `ATTACH 'ducklake:postgres:<conninfo>'`.
    #
    # ```
    # require "arrow-ducklake/postgres"
    #
    # catalog = Arrow::DuckLake.open_postgres("postgres://user@host/lake", data_path: "/data/lake/")
    # ```
    #
    # `schema` is the PostgreSQL schema with the tables, `META_SCHEMA` in DuckDB. A commit waits for
    # other writers of the catalog for at most `busy_timeout`, and then raises `ConflictError`. The
    # default is the `lock_timeout` of the server, or 30 seconds if it has none.
    # See `SQL::Catalog.open` for the other options.
    def self.open_postgres(conninfo : String, data_path : String? = nil, schema : String = "public", create : Bool = true, busy_timeout : Time::Span? = nil, **options) : SQL::Catalog
      backend = SQL::PostgresBackend.new(conninfo, schema: schema, create: create, busy_timeout: busy_timeout)
      begin
        SQL::Catalog.open(backend, **options, data_path: data_path, create: create)
      rescue ex
        backend.close
        raise ex
      end
    end

    # Migrates the lake of the JSON catalog `source` to a new catalog in a PostgreSQL database.
    # See `SQL::Catalog.import` for the options and what to observe.
    def self.migrate_to_postgres(source : Catalog, conninfo : String, schema : String = "public", busy_timeout : Time::Span? = nil, **options) : SQL::Catalog
      backend = SQL::PostgresBackend.new(conninfo, schema: schema, create: true, busy_timeout: busy_timeout)
      begin
        SQL::Catalog.import(source, backend, **options)
      rescue ex
        backend.close
        raise ex
      end
    end
  end
end
