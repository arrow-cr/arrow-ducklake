module Arrow
  module DuckLake
    # DuckLake catalogs stored in a SQL database, following the published
    # [DuckLake specification](https://ducklake.select/docs/stable/specification/introduction).
    #
    # Nothing here depends on a database driver. `require "arrow-ducklake/sqlite"` or
    # `require "arrow-ducklake/postgres"` adds a `Backend` and the matching `Catalog` constructor.
    module SQL
      # A value read from or written to the catalog database.
      alias Value = Nil | Bool | Int64 | Float64 | String | Bytes

      # One result row of a catalog query.
      alias Row = Array(Value)

      # An open transaction on the catalog database.
      abstract class Connection
        # Runs `sql`, with `?` placeholders for `args`, and returns every row.
        abstract def query(sql : String, args : Array(Value) = [] of Value) : Array(Row)

        # Yields every row of a query, always in the same `Row`. This is for tables with an entry for
        # every data file. `kinds` has the kind of each column: `i` for an integer, `s` for text and
        # `b` for a truth value.
        def each(sql : String, args : Array(Int64), kinds : String, & : Row ->) : Nil
          query(sql, args.map(&.as(Value))).each { |row| yield row }
        end

        # Runs `sql`, with `?` placeholders for `args`, and returns the number of changed rows.
        abstract def exec(sql : String, args : Array(Value) = [] of Value) : Int64

        # Returns the column names of `table` in order, or an empty array if it does not exist.
        abstract def column_names(table : String) : Array(String)

        # Returns `true` if `table` exists.
        def table_exists?(table : String) : Bool
          !column_names(table).empty?
        end

        # Whether the database is asked to leave out data files with `FileFilter`. It is not worth it
        # for one in the same process, which gives all of them in no time.
        def filters_files? : Bool
          false
        end

        # Inserts `rows` into `table`.
        def insert(table : String, columns : Enumerable(String), rows : Array(Row)) : Nil
          return if rows.empty?
          sql = "INSERT INTO #{SQL.quote(table)} (#{columns.join(", ") { |c| SQL.quote(c) }}) VALUES (#{columns.join(", ") { "?" }})"
          rows.each { |row| exec(sql, row) }
        end

        # Returns the first row of a query, if any.
        def query_one?(sql : String, args : Array(Value) = [] of Value) : Row?
          query(sql, args).first?
        end
      end

      # A database that can hold a DuckLake catalog. `Catalog` serializes nothing itself:
      # it relies on `#write` to run commits one after the other, also across processes.
      abstract class Backend
        # Runs the block in a transaction that sees one consistent state. The block runs
        # again if the database was busy, so it must not have side effects.
        abstract def read_transaction(& : Connection ->) : Nil

        # Runs the block in the only write transaction of the database and commits it. The
        # block runs again if the database was busy or another writer won.
        abstract def write_transaction(& : Connection ->) : Nil

        # SQL column type used for a value of kind `type` in a metadata table.
        abstract def ddl_type(type : ColumnKind) : String

        # SQL column type that stores a DuckLake column of `type` in an inlined data table.
        abstract def inlined_type(type : String) : String

        # Expression that reads `column`, a quoted name of `type` in an inlined data table.
        abstract def inlined_read(column : String, type : String) : String

        # Converts the text or typed `value` of a DuckLake column for an inlined data table.
        abstract def inlined_write(value : Value, type : String) : Value

        # Returns `true` if text columns of inlined data tables can hold NUL characters.
        def inlined_nul? : Bool
          true
        end

        # Changes the columns of an inlined data table to the types of `#inlined_type`, for databases
        # where older versions of DuckLake used others. `types` are DuckLake types by column name.
        def convert_inlined(conn : Connection, table : String, types : Hash(String, String)) : Nil
        end

        # Name of the database product, used in messages.
        abstract def name : String

        # Closes all connections.
        abstract def close : Nil

        # Runs the block like `#read_transaction` and returns its value.
        def read(& : Connection -> T) : T forall T
          result : T | Unset = Unset.new
          read_transaction { |conn| result = yield conn }
          result.as(T)
        end

        # Runs the block like `#write_transaction` and returns its value.
        def write(& : Connection -> T) : T forall T
          result : T | Unset = Unset.new
          write_transaction { |conn| result = yield conn }
          result.as(T)
        end
      end

      # :nodoc:
      struct Unset
      end

      # Kinds of columns in the metadata tables.
      enum ColumnKind
        BigInt
        Text
        Boolean
        UUID
        TimestampTZ
      end

      # Quotes an SQL identifier.
      # Most identifiers in the list of one statement.
      private MAX_LIST = 1000

      # Yields lists of all `ids` for the condition `IN (...)`, and how many each has. A statement for
      # every one of them would take a round trip to the database, and often search a whole table.
      def self.each_list(ids : Array(Int64), & : String, Int32 ->) : Nil
        ids.each_slice(MAX_LIST) { |slice| yield slice.join(", "), slice.size }
      end

      # :nodoc:
      def self.quote(name : String) : String
        "\"#{name.gsub('"', "\"\"")}\""
      end

      # :nodoc:
      def self.int(value : Value) : Int64
        value.as?(Int64) || raise DuckLakeError.new("Corrupt DuckLake catalog: expected an integer, got #{value.inspect}")
      end

      # :nodoc:
      def self.int?(value : Value) : Int64?
        value.nil? ? nil : int(value)
      end

      # :nodoc:
      #
      # Largest number of bytes, rows or objects that a catalog can state, so that calculations
      # with them cannot overflow.
      MAX_SIZE = 1_i64 << 47

      # :nodoc:
      def self.size(value : Value) : Int64
        size = int(value)
        raise DuckLakeError.new("Corrupt DuckLake catalog: #{size} is not a valid number") unless 0 <= size <= MAX_SIZE
        size
      end

      # :nodoc:
      def self.size?(value : Value) : Int64?
        value.nil? ? nil : size(value)
      end

      # :nodoc:
      def self.str(value : Value) : String
        str?(value) || raise DuckLakeError.new("Corrupt DuckLake catalog: expected a string, got NULL")
      end

      # :nodoc:
      def self.str?(value : Value) : String?
        text = case value
               when Nil, String then value
               when Bytes       then String.new(value)
               else                  value.to_s
               end
        raise DuckLakeError.new("Corrupt DuckLake catalog: a text is not UTF-8") unless text.nil? || text.valid_encoding?
        text
      end

      # :nodoc:
      def self.bool(value : Value, default : Bool = false) : Bool
        case value
        when Nil    then default
        when Bool   then value
        when Int64  then value != 0
        when String then value.in?("1", "true", "t")
        else             raise DuckLakeError.new("Corrupt DuckLake catalog: expected a boolean, got #{value.inspect}")
        end
      end

      # :nodoc:
      #
      # Waits before attempt `attempt` (from 0) of a contended transaction.
      def self.backoff(attempt : Int32) : Nil
        limit = Math.min(1 << Math.min(attempt, 7), 100)
        sleep (Random.rand(1..limit)).milliseconds
      end
    end
  end
end
