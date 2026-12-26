module Arrow
  module DuckLake
    module SQL
      # :nodoc:
      #
      # Kinds of catalog databases that a location can name.
      module Location
        # Options of `Catalog.open`.
        alias Options = NamedTuple(data_path: String?, store: ::ObjectStore?, store_root: String?, create: Bool, migrate: Bool,
          data_inlining_row_limit: Int32?, max_retries: Int32, override_data_path: Bool, encrypted: Bool)

        # Opens a catalog of one kind.
        alias Opener = Proc(String, Options, Catalog)

        OPENERS = {} of String => Opener

        # Splits `text`, in the form that DuckDB attaches, into the kind of database and its address.
        def self.parse(text : String) : {String, String}
          text = text.lchop("ducklake:")
          return {"postgres", text} if text.starts_with?("postgres://") || text.starts_with?("postgresql://")
          kind, separator, rest = text.partition(':')
          return {kind.sub("postgresql", "postgres"), rest} if !separator.empty? && kind.in?("sqlite", "postgres", "postgresql", "mysql", "duckdb", "quack", "motherduck", "md")
          return {"json", text} if text.ends_with?(".json")
          {file_kind(text), text}
        end

        private def self.file_kind(path : String) : String
          return "directory" if ::File.directory?(path)
          return path.ends_with?(".sqlite") || path.ends_with?(".sqlite3") ? "sqlite" : "unknown" unless ::File.exists?(path)
          header = Bytes.new(16)
          size = ::File.open(path, "rb", &.read_greedy(header))
          case
          when size == 16 && header == "SQLite format 3\0".to_slice then "sqlite"
          when size >= 12 && header[8, 4] == "DUCK".to_slice        then "duckdb"
          else                                                           "unknown"
          end
        end

        # :nodoc:
        def self.duckdb_error(path : String) : Arrow::UnsupportedError
          Arrow::UnsupportedError.new("#{path.inspect} is a DuckDB database, which only DuckDB itself can read. Keep the catalog in SQLite or PostgreSQL to share it (ATTACH 'ducklake:sqlite:...'); COPY FROM DATABASE in DuckDB copies a lake to a new catalog")
        end

        # :nodoc:
        def self.open(text : String, options : Options) : Catalog
          kind, address = parse(text)
          if opener = OPENERS[kind]?
            return opener.call(address, options)
          end
          raise case kind
          when "sqlite"            then ArgumentError.new("SQLite catalogs need require \"arrow-ducklake/sqlite\"")
          when "postgres"          then ArgumentError.new("PostgreSQL catalogs need require \"arrow-ducklake/postgres\"")
          when "duckdb"            then duckdb_error(address)
          when "mysql"             then Arrow::UnsupportedError.new("DuckLake catalogs in MySQL are not supported; use SQLite or PostgreSQL")
          when "json", "directory" then ArgumentError.new("#{address.inspect} is not a database. Open a JSON catalog with DuckLake::Catalog.open, or migrate it with DuckLake.migrate_to_sqlite")
          else
            ArgumentError.new("Cannot tell the kind of the DuckLake catalog #{address.inspect}. Name it like DuckDB does, for example sqlite:#{address}")
          end
        end
      end
    end

    # Opens the DuckLake catalog at `location`, which has the form that DuckDB attaches, with or
    # without `ducklake:`. What it can name depends on the backends that were required.
    #
    # ```
    # require "arrow-ducklake/sqlite"
    # require "arrow-ducklake/postgres"
    #
    # Arrow::DuckLake.open("ducklake:sqlite:metadata.sqlite")
    # Arrow::DuckLake.open("postgres://user@host/lake", data_path: "s3://bucket/lake/", store: bucket)
    # ```
    #
    # See `SQL::Catalog.open` for the options.
    def self.open(
      location : String,
      data_path : String? = nil,
      create : Bool = true,
      migrate : Bool = false,
      store : ::ObjectStore? = nil,
      store_root : String? = nil,
      data_inlining_row_limit : Int32? = nil,
      max_retries : Int32 = SQL::Catalog::DEFAULT_RETRIES,
      override_data_path : Bool = false,
      encrypted : Bool = false,
    ) : SQL::Catalog
      SQL::Location.open(location, {
        data_path: data_path, store: store, store_root: store_root, create: create, migrate: migrate, data_inlining_row_limit: data_inlining_row_limit,
        max_retries: max_retries, override_data_path: override_data_path, encrypted: encrypted,
      })
    end
  end
end
