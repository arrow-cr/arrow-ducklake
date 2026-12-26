module Arrow
  module DuckLake
    # Point-in-time catalog transaction record stored in `ducklake_snapshot`.
    # Tracks monotonic `snapshot_id`, creation timestamp (`snapshot_time` in Unix
    # epoch milliseconds), `schema_version`, and next catalog/file ID sequences.
    #
    # ```
    # catalog.snapshots.each do |snap|
    #   puts "snapshot=#{snap.snapshot_id} schema_v=#{snap.schema_version} at=#{snap.snapshot_time}"
    # end
    # ```
    struct Snapshot
      include JSON::Serializable

      # :nodoc:
      def metadata_key : {Int64}
        {@snapshot_id}
      end

      # Monotonically increasing snapshot identifier starting at `0`.
      getter snapshot_id : Int64
      # Snapshot creation timestamp in Unix epoch milliseconds (UTC).
      getter snapshot_time : Int64
      # Monotonically increasing schema version incremented on DDL changes.
      getter schema_version : Int64
      # Next available catalog object ID (used for schemas, tables, and columns).
      getter next_catalog_id : Int64
      # Next available file ID (used for data files and positional delete files).
      getter next_file_id : Int64

      # Creates a `Snapshot` transaction record.
      def initialize(
        @snapshot_id : Int64,
        @snapshot_time : Int64,
        @schema_version : Int64,
        @next_catalog_id : Int64,
        @next_file_id : Int64,
      )
      end
    end

    # Namespace/schema definition record stored in `ducklake_schema`, valid
    # across the half-open snapshot range `[begin_snapshot, end_snapshot)`.
    #
    # ```
    # schema_rec = catalog.create_schema("analytics")
    # schema_rec.visible_at?(catalog.current_snapshot_id) # => true
    # ```
    struct SchemaRecord
      include JSON::Serializable

      # :nodoc:
      def metadata_key : {Int64, Int64}
        {@schema_id, @begin_snapshot}
      end

      # Permanent numeric identifier of the schema.
      getter schema_id : Int64
      # Unique UUID string identifying the schema.
      getter schema_uuid : String
      # Snapshot ID at which this schema became visible (inclusive).
      getter begin_snapshot : Int64
      # Snapshot ID at which this schema was dropped (exclusive), or `nil` if active.
      property end_snapshot : Int64?
      # Logical schema name.
      getter schema_name : String
      # Relative object-store directory path for tables in this schema.
      getter path : String

      # Creates a `SchemaRecord` metadata entry.
      def initialize(
        @schema_id : Int64,
        @schema_uuid : String,
        @begin_snapshot : Int64,
        @schema_name : String,
        @path : String,
        @end_snapshot : Int64? = nil,
      )
      end

      # Returns `true` if this schema is active at `snapshot_id`.
      def visible_at?(snapshot_id : Int64) : Bool
        @begin_snapshot <= snapshot_id && (@end_snapshot.nil? || @end_snapshot.not_nil! > snapshot_id)
      end
    end

    # Logical table definition record stored in `ducklake_table`, scoped to a
    # `schema_id` and valid across `[begin_snapshot, end_snapshot)`.
    #
    # ```
    # tbl_rec = catalog.create_table("analytics", "sales", schema)
    # tbl_rec.table_name # => "sales"
    # ```
    struct TableRecord
      include JSON::Serializable

      # :nodoc:
      def metadata_key : {Int64, Int64}
        {@table_id, @begin_snapshot}
      end

      # Permanent numeric identifier of the table.
      getter table_id : Int64
      # Unique UUID string identifying the table.
      getter table_uuid : String
      # Snapshot ID at which this table became visible (inclusive).
      getter begin_snapshot : Int64
      # Snapshot ID at which this table was dropped (exclusive), or `nil` if active.
      property end_snapshot : Int64?
      # Owning `SchemaRecord#schema_id`.
      getter schema_id : Int64
      # Logical table name within its schema.
      getter table_name : String
      # Relative object-store directory path for this table's Parquet files.
      getter path : String

      # Creates a `TableRecord` metadata entry.
      def initialize(
        @table_id : Int64,
        @table_uuid : String,
        @begin_snapshot : Int64,
        @schema_id : Int64,
        @table_name : String,
        @path : String,
        @end_snapshot : Int64? = nil,
      )
      end

      # Returns `true` if this table is active at `snapshot_id`.
      def visible_at?(snapshot_id : Int64) : Bool
        @begin_snapshot <= snapshot_id && (@end_snapshot.nil? || @end_snapshot.not_nil! > snapshot_id)
      end
    end

    # Versioned column definition record stored in `ducklake_column`.
    # Preserves a permanent `column_id` across renames so older Parquet files and
    # `FileColumnStats` remain aligned across schema evolution.
    #
    # ```
    # tbl.columns.each do |col|
    #   puts "#{col.column_id}: #{col.column_name} (#{col.column_type})"
    # end
    # ```
    struct ColumnRecord
      include JSON::Serializable

      # :nodoc:
      def metadata_key : {Int64, Int64}
        {@column_id, @begin_snapshot}
      end

      # Permanent column identifier preserved across renames.
      getter column_id : Int64
      # Snapshot ID at which this column version became active (inclusive).
      getter begin_snapshot : Int64
      # Snapshot ID at which this column version was renamed or dropped (exclusive), or `nil` if active.
      property end_snapshot : Int64?
      # Owning `TableRecord#table_id`.
      getter table_id : Int64
      # Zero-based ordinal position of the column within the table schema.
      getter column_order : Int32
      # Logical column name at this version.
      getter column_name : String
      # DuckLake SQL type name (see `Types`).
      getter column_type : String
      # Whether the column permits null values.
      getter? nullable : Bool
      # Optional string-encoded default value for rows written before this column existed.
      getter initial_default : String?

      # Creates a versioned `ColumnRecord` metadata entry.
      def initialize(
        @column_id : Int64,
        @begin_snapshot : Int64,
        @table_id : Int64,
        @column_order : Int32,
        @column_name : String,
        @column_type : String,
        @nullable : Bool = true,
        @initial_default : String? = nil,
        @end_snapshot : Int64? = nil,
      )
      end

      # Returns `true` if this column version is active at `snapshot_id`.
      def visible_at?(snapshot_id : Int64) : Bool
        @begin_snapshot <= snapshot_id && (@end_snapshot.nil? || @end_snapshot.not_nil! > snapshot_id)
      end

      # Converts this column definition into an `Arrow::Field` using `Types.to_arrow_type`.
      def to_arrow_field : Arrow::Field
        Arrow::Field.new(@column_name, Types.to_arrow_type(@column_type), nullable: @nullable)
      end
    end

    # Registered Parquet data file record stored in `ducklake_data_file`, tracking
    # table ownership, snapshot visibility `[begin_snapshot, end_snapshot)`, file
    # ordering, row counts, byte size, and global `row_id_start`.
    #
    # ```
    # tbl.data_files.each do |df|
    #   puts "#{df.path}: #{df.record_count} rows (#{df.file_size_bytes} bytes)"
    # end
    # ```
    struct DataFileRecord
      include JSON::Serializable

      # :nodoc:
      def metadata_key : {Int64}
        {@data_file_id}
      end

      # Unique numeric identifier of the data file.
      getter data_file_id : Int64
      # Owning `TableRecord#table_id`.
      getter table_id : Int64
      # Snapshot ID at which this data file was added (inclusive).
      getter begin_snapshot : Int64
      # Snapshot ID at which this data file was removed/overwritten (exclusive), or `nil` if active.
      property end_snapshot : Int64?
      # Deterministic scan order index assigned when the file was committed.
      getter file_order : Int64
      # Object-store path of the Parquet data file.
      getter path : String
      # Storage file format identifier (defaults to `"PARQUET"`).
      getter file_format : String
      # Number of rows stored in the data file (before positional deletes).
      getter record_count : Int64
      # Encoded file size in bytes in the backing `ObjectStore`.
      getter file_size_bytes : Int64
      # Starting global row ID offset for rows in this data file.
      getter row_id_start : Int64

      # Creates a `DataFileRecord` metadata entry.
      def initialize(
        @data_file_id : Int64,
        @table_id : Int64,
        @begin_snapshot : Int64,
        @file_order : Int64,
        @path : String,
        @record_count : Int64,
        @file_size_bytes : Int64,
        @row_id_start : Int64 = 0_i64,
        @file_format : String = "PARQUET",
        @end_snapshot : Int64? = nil,
      )
      end

      # Returns `true` if this data file is active at `snapshot_id`.
      def visible_at?(snapshot_id : Int64) : Bool
        @begin_snapshot <= snapshot_id && (@end_snapshot.nil? || @end_snapshot.not_nil! > snapshot_id)
      end
    end

    # Registered Parquet positional delete file record stored in
    # `ducklake_delete_file`, linked to a specific `data_file_id` and valid across
    # `[begin_snapshot, end_snapshot)`.
    #
    # ```
    # tbl.delete_files.each do |del|
    #   puts "delete file #{del.path} removes #{del.delete_count} rows from file #{del.data_file_id}"
    # end
    # ```
    struct DeleteFileRecord
      include JSON::Serializable

      # :nodoc:
      def metadata_key : {Int64}
        {@delete_file_id}
      end

      # Unique numeric identifier of the positional delete file.
      getter delete_file_id : Int64
      # Owning `TableRecord#table_id`.
      getter table_id : Int64
      # Snapshot ID at which this delete file took effect (inclusive).
      getter begin_snapshot : Int64
      # Snapshot ID at which this delete file was superseded (exclusive), or `nil` if active.
      property end_snapshot : Int64?
      # Target `DataFileRecord#data_file_id` whose rows are masked by this delete file.
      getter data_file_id : Int64
      # Object-store path of the Parquet positional delete file.
      getter path : String
      # Number of deleted row positions recorded in this file.
      getter delete_count : Int64
      # Encoded file size in bytes in the backing `ObjectStore`.
      getter file_size_bytes : Int64

      # Creates a `DeleteFileRecord` metadata entry.
      def initialize(
        @delete_file_id : Int64,
        @table_id : Int64,
        @begin_snapshot : Int64,
        @data_file_id : Int64,
        @path : String,
        @delete_count : Int64,
        @file_size_bytes : Int64,
        @end_snapshot : Int64? = nil,
      )
      end

      # Returns `true` if this positional delete file is active at `snapshot_id`.
      def visible_at?(snapshot_id : Int64) : Bool
        @begin_snapshot <= snapshot_id && (@end_snapshot.nil? || @end_snapshot.not_nil! > snapshot_id)
      end
    end

    # Per-file, per-column statistics record stored in `ducklake_file_column_stats`
    # (`value_count`, `null_count`, string-encoded `min_value` and `max_value`)
    # keyed by permanent `column_id` for `FilePruner` predicate pruning.
    #
    # ```
    # stat = Arrow::DuckLake::FileColumnStats.new(
    #   data_file_id: 1_i64,
    #   table_id: 2_i64,
    #   column_id: 3_i64,
    #   value_count: 100_i64,
    #   null_count: 0_i64,
    #   min_value: "10.0",
    #   max_value: "250.0",
    # )
    # ```
    struct FileColumnStats
      include JSON::Serializable

      # :nodoc:
      def metadata_key : {Int64, Int64}
        {@data_file_id, @column_id}
      end

      # Associated `DataFileRecord#data_file_id`.
      getter data_file_id : Int64
      # Owning `TableRecord#table_id`.
      getter table_id : Int64
      # Permanent `ColumnRecord#column_id` these bounds describe.
      getter column_id : Int64
      # Total number of values (including nulls) scanned for this column in the file.
      getter value_count : Int64
      # Number of null values for this column in the file.
      getter null_count : Int64
      # String-encoded minimum non-null value, or `nil` if all values are null or incomparable.
      getter min_value : String?
      # String-encoded maximum non-null value, or `nil` if all values are null or incomparable.
      getter max_value : String?

      # Creates a `FileColumnStats` record for one column of a data file.
      def initialize(
        @data_file_id : Int64,
        @table_id : Int64,
        @column_id : Int64,
        @value_count : Int64,
        @null_count : Int64,
        @min_value : String? = nil,
        @max_value : String? = nil,
      )
      end
    end

    # Complete relational state of a DuckLake catalog across all 7 normalized metadata tables.
    #
    # ```
    # state = Arrow::DuckLake::MetadataState.new
    # state.current_snapshot.snapshot_id # => 0_i64
    # restored = Arrow::DuckLake::MetadataState.from_json_bytes(state.to_json.to_slice)
    # ```
    class MetadataState
      include JSON::Serializable

      # Ordered list of committed catalog `Snapshot`s.
      property snapshots : Array(Snapshot)
      # All schema versions (`ducklake_schema`).
      property schemas : Array(SchemaRecord)
      # All table versions (`ducklake_table`).
      property tables : Array(TableRecord)
      # All column versions (`ducklake_column`).
      property columns : Array(ColumnRecord)
      # All registered data files (`ducklake_data_file`).
      property data_files : Array(DataFileRecord)
      # All registered positional delete files (`ducklake_delete_file`).
      property delete_files : Array(DeleteFileRecord)
      # All per-file column statistics (`ducklake_file_column_stats`).
      getter file_column_stats : Array(FileColumnStats)

      def file_column_stats=(value : Array(FileColumnStats)) : Array(FileColumnStats)
        @stats_index_lock.synchronize do
          @file_column_stats = value
          @stats_by_table = nil
          @stats_indexed_count.clear
        end
        value
      end

      @[JSON::Field(ignore: true)]
      @stats_index_lock = Sync::Mutex.new
      @[JSON::Field(ignore: true)]
      @stats_by_table : Hash(Int64, Hash(Int64, Array(FileColumnStats)))? = nil
      @[JSON::Field(ignore: true)]
      @stats_indexed_count = Hash(Int64, Int32).new

      # Returns a lazily maintained index of `file_column_stats` for `table_id` only,
      # keyed by `data_file_id`, avoiding both full-catalog scans on repeat plans and
      # upfront indexing of unrelated tables after a commit.
      def stats_for_table(table_id : Int64) : Hash(Int64, Array(FileColumnStats))?
        @stats_index_lock.synchronize do
          index = (@stats_by_table ||= Hash(Int64, Hash(Int64, Array(FileColumnStats))).new)
          seen = @stats_indexed_count[table_id]? || 0
          by_file = index[table_id]?
          if by_file.nil? || @file_column_stats.size < seen
            by_file = Hash(Int64, Array(FileColumnStats)).new
            index[table_id] = by_file
            seen = 0
          end
          if seen < @file_column_stats.size
            seen.upto(@file_column_stats.size - 1) do |i|
              st = @file_column_stats.unsafe_fetch(i)
              next unless st.table_id == table_id
              (by_file[st.data_file_id] ||= [] of FileColumnStats) << st
            end
            @stats_indexed_count[table_id] = @file_column_stats.size
          end
          by_file.empty? ? nil : by_file
        end
      end

      # Creates a `MetadataState` initialized with snapshot `0` and empty metadata tables
      # by default.
      def initialize(
        @snapshots : Array(Snapshot) = [
          Snapshot.new(
            snapshot_id: 0_i64,
            snapshot_time: Time.utc.to_unix_ms,
            schema_version: 0_i64,
            next_catalog_id: 1_i64,
            next_file_id: 1_i64,
          ),
        ],
        @schemas : Array(SchemaRecord) = [] of SchemaRecord,
        @tables : Array(TableRecord) = [] of TableRecord,
        @columns : Array(ColumnRecord) = [] of ColumnRecord,
        @data_files : Array(DataFileRecord) = [] of DataFileRecord,
        @delete_files : Array(DeleteFileRecord) = [] of DeleteFileRecord,
        @file_column_stats : Array(FileColumnStats) = [] of FileColumnStats,
      )
      end

      # Returns the latest committed `Snapshot`.
      def current_snapshot : Snapshot
        @snapshots.last
      end

      private alias FastJson = Arrow::Dataset::FastJson

      # Fast zero-key-allocation byte-pointer JSON parser for `MetadataState`,
      # falling back to `MetadataState.from_json` on any escaped/unusual JSON syntax.
      def self.from_json_bytes(raw : Bytes) : MetadataState
        raise DuckLakeError.new("Invalid DuckLake metadata: malformed UTF-8") unless Unicode.valid?(raw)
        state = parse(raw)
        state.validate!
        state
      rescue ex : JSON::Error | OverflowError | ArgumentError
        raise DuckLakeError.new("Invalid DuckLake metadata: #{ex.message}", cause: ex)
      end

      # Parses valid UTF-8 without checking what it says.
      protected def self.parse(raw : Bytes) : MetadataState
        try_parse_fast(raw) || from_json(String.new(raw))
      end

      # Checks the invariants every reader relies on.
      protected def validate! : Nil
        raise DuckLakeError.new("Invalid DuckLake metadata: no snapshots") if @snapshots.empty?
        @snapshots.each_cons_pair do |a, b|
          raise DuckLakeError.new("Invalid DuckLake metadata: snapshot ids are not increasing") if b.snapshot_id <= a.snapshot_id
        end
        if @data_files.any? { |f| f.record_count < 0 || f.file_size_bytes < 0 }
          raise DuckLakeError.new("Invalid DuckLake metadata: negative data file size")
        end
        in_range = @snapshots.all? { |s| s.snapshot_id < MAX_NUMBER && s.schema_version < MAX_NUMBER && s.next_catalog_id < MAX_NUMBER && s.next_file_id < MAX_NUMBER } &&
                   @data_files.all? { |f| f.record_count < MAX_NUMBER && f.file_size_bytes < MAX_NUMBER && f.file_order < MAX_NUMBER && f.row_id_start < MAX_NUMBER }
        raise DuckLakeError.new("Invalid DuckLake metadata: a number is too large") unless in_range
      end

      # Far more than any lake has of anything, and little enough to add without overflow.
      private MAX_NUMBER = 1_i64 << 56

      # Marks numbers absent from a record, which the strict parser then reports.
      private MISSING = Int64::MIN

      private def self.try_parse_fast(raw : Bytes) : MetadataState?
        ptr = raw.to_unsafe
        len = raw.size
        i = FastJson.skip_ws(ptr, 0, len)
        return nil unless i < len && ptr[i] == '{'.ord.to_u8
        i += 1

        snapshots : Array(Snapshot)? = nil
        schemas : Array(SchemaRecord)? = nil
        tables : Array(TableRecord)? = nil
        columns : Array(ColumnRecord)? = nil
        data_files : Array(DataFileRecord)? = nil
        delete_files : Array(DeleteFileRecord)? = nil
        file_column_stats : Array(FileColumnStats)? = nil

        while i < len
          i = FastJson.skip_ws(ptr, i, len)
          return nil if i >= len
          if ptr[i] == '}'.ord.to_u8
            i += 1
            break
          end
          if ptr[i] == ','.ord.to_u8
            i = FastJson.skip_ws(ptr, i + 1, len)
          end
          kres = FastJson.read_key_span(ptr, i, len)
          return nil unless kres
          ks, klen, i = kres
          i = FastJson.skip_ws(ptr, i, len)
          return nil unless i < len && ptr[i] == ':'.ord.to_u8
          i = FastJson.skip_ws(ptr, i + 1, len)
          return nil if i >= len

          if FastJson.match_key?(ptr, ks, klen, "snapshots")
            arr, ni = parse_snapshots(ptr, i, len)
            return nil unless arr
            snapshots = arr
            i = ni
          elsif FastJson.match_key?(ptr, ks, klen, "schemas")
            arr, ni = parse_schemas(ptr, i, len)
            return nil unless arr
            schemas = arr
            i = ni
          elsif FastJson.match_key?(ptr, ks, klen, "tables")
            arr, ni = parse_tables(ptr, i, len)
            return nil unless arr
            tables = arr
            i = ni
          elsif FastJson.match_key?(ptr, ks, klen, "columns")
            arr, ni = parse_columns(ptr, i, len)
            return nil unless arr
            columns = arr
            i = ni
          elsif FastJson.match_key?(ptr, ks, klen, "data_files")
            arr, ni = parse_data_files(ptr, i, len)
            return nil unless arr
            data_files = arr
            i = ni
          elsif FastJson.match_key?(ptr, ks, klen, "delete_files")
            arr, ni = parse_delete_files(ptr, i, len)
            return nil unless arr
            delete_files = arr
            i = ni
          elsif FastJson.match_key?(ptr, ks, klen, "file_column_stats")
            arr, ni = parse_file_column_stats(ptr, i, len)
            return nil unless arr
            file_column_stats = arr
            i = ni
          else
            return nil
          end
        end

        return nil unless FastJson.skip_ws(ptr, i, len) == len
        return nil unless snapshots && schemas && tables && columns && data_files && delete_files && file_column_stats
        new(
          snapshots: snapshots,
          schemas: schemas,
          tables: tables,
          columns: columns,
          data_files: data_files,
          delete_files: delete_files,
          file_column_stats: file_column_stats,
        )
      end

      private def self.parse_array(ptr : Pointer(UInt8), i : Int32, len : Int32, & : Int32 -> {Int32, Bool}) : Int32
        return -1 unless i < len && ptr[i] == '['.ord.to_u8
        i = FastJson.skip_ws(ptr, i + 1, len)
        return -1 if i >= len
        return i + 1 if ptr[i] == ']'.ord.to_u8
        loop do
          ni, ok = yield i
          return -1 unless ok
          i = FastJson.skip_ws(ptr, ni, len)
          return -1 if i >= len
          if ptr[i] == ','.ord.to_u8
            i = FastJson.skip_ws(ptr, i + 1, len)
          elsif ptr[i] == ']'.ord.to_u8
            return i + 1
          else
            return -1
          end
        end
      end

      private def self.parse_object(ptr : Pointer(UInt8), i : Int32, len : Int32, & : Int32, Int32, Int32 -> {Int32, Bool}) : Int32
        return -1 unless i < len && ptr[i] == '{'.ord.to_u8
        i = FastJson.skip_ws(ptr, i + 1, len)
        return -1 if i >= len
        return i + 1 if ptr[i] == '}'.ord.to_u8
        loop do
          kres = FastJson.read_key_span(ptr, i, len)
          return -1 unless kres
          ks, klen, i = kres
          i = FastJson.skip_ws(ptr, i, len)
          return -1 unless i < len && ptr[i] == ':'.ord.to_u8
          i = FastJson.skip_ws(ptr, i + 1, len)
          return -1 if i >= len
          ni, ok = yield ks, klen, i
          return -1 unless ok
          i = FastJson.skip_ws(ptr, ni, len)
          return -1 if i >= len
          if ptr[i] == ','.ord.to_u8
            i = FastJson.skip_ws(ptr, i + 1, len)
          elsif ptr[i] == '}'.ord.to_u8
            return i + 1
          else
            return -1
          end
        end
      end

      private def self.parse_snapshots(ptr : Pointer(UInt8), i : Int32, len : Int32) : {Array(Snapshot)?, Int32}
        out = Array(Snapshot).new
        ni = parse_array(ptr, i, len) do |pos|
          sid = MISSING; stime = MISSING; sver = MISSING; ncat = MISSING; nfile = MISSING
          ep = parse_object(ptr, pos, len) do |ks, klen, vp|
            res = FastJson.read_i64(ptr, vp, len)
            next {vp, false} unless res
            v, np = res
            if FastJson.match_key?(ptr, ks, klen, "snapshot_id")
              sid = v
            elsif FastJson.match_key?(ptr, ks, klen, "snapshot_time")
              stime = v
            elsif FastJson.match_key?(ptr, ks, klen, "schema_version")
              sver = v
            elsif FastJson.match_key?(ptr, ks, klen, "next_catalog_id")
              ncat = v
            elsif FastJson.match_key?(ptr, ks, klen, "next_file_id")
              nfile = v
            else
              next {vp, false}
            end
            {np, true}
          end
          next {pos, false} if ep < 0
          next {pos, false} if sid == MISSING || stime == MISSING || sver == MISSING || ncat == MISSING || nfile == MISSING
          out << Snapshot.new(sid, stime, sver, ncat, nfile)
          {ep, true}
        end
        ni < 0 ? {nil, i} : {out, ni}
      end

      private def self.parse_schemas(ptr : Pointer(UInt8), i : Int32, len : Int32) : {Array(SchemaRecord)?, Int32}
        out = Array(SchemaRecord).new
        ni = parse_array(ptr, i, len) do |pos|
          sid = MISSING; uuid = ""; bsnap = MISSING; esnap : Int64? = nil; name = ""; path = ""
          ep = parse_object(ptr, pos, len) do |ks, klen, vp|
            if FastJson.match_key?(ptr, ks, klen, "schema_id")
              res = FastJson.read_i64(ptr, vp, len); next {vp, false} unless res; sid, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "schema_uuid")
              res = FastJson.read_string(ptr, vp, len); next {vp, false} unless res; uuid, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "begin_snapshot")
              res = FastJson.read_i64(ptr, vp, len); next {vp, false} unless res; bsnap, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "end_snapshot")
              v, np, ok = FastJson.read_nullable_i64(ptr, vp, len); next {vp, false} unless ok; esnap = v; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "schema_name")
              res = FastJson.read_string(ptr, vp, len); next {vp, false} unless res; name, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "path")
              res = FastJson.read_string(ptr, vp, len); next {vp, false} unless res; path, np = res; {np, true}
            else
              {vp, false}
            end
          end
          next {pos, false} if ep < 0
          next {pos, false} if sid == MISSING || bsnap == MISSING || uuid.empty? || name.empty? || path.empty?
          out << SchemaRecord.new(sid, uuid, bsnap, name, path, esnap)
          {ep, true}
        end
        ni < 0 ? {nil, i} : {out, ni}
      end

      private def self.parse_tables(ptr : Pointer(UInt8), i : Int32, len : Int32) : {Array(TableRecord)?, Int32}
        out = Array(TableRecord).new
        ni = parse_array(ptr, i, len) do |pos|
          tid = MISSING; uuid = ""; bsnap = MISSING; esnap : Int64? = nil; sid = MISSING; name = ""; path = ""
          ep = parse_object(ptr, pos, len) do |ks, klen, vp|
            if FastJson.match_key?(ptr, ks, klen, "table_id")
              res = FastJson.read_i64(ptr, vp, len); next {vp, false} unless res; tid, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "table_uuid")
              res = FastJson.read_string(ptr, vp, len); next {vp, false} unless res; uuid, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "begin_snapshot")
              res = FastJson.read_i64(ptr, vp, len); next {vp, false} unless res; bsnap, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "end_snapshot")
              v, np, ok = FastJson.read_nullable_i64(ptr, vp, len); next {vp, false} unless ok; esnap = v; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "schema_id")
              res = FastJson.read_i64(ptr, vp, len); next {vp, false} unless res; sid, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "table_name")
              res = FastJson.read_string(ptr, vp, len); next {vp, false} unless res; name, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "path")
              res = FastJson.read_string(ptr, vp, len); next {vp, false} unless res; path, np = res; {np, true}
            else
              {vp, false}
            end
          end
          next {pos, false} if ep < 0
          next {pos, false} if tid == MISSING || bsnap == MISSING || sid == MISSING || uuid.empty? || name.empty? || path.empty?
          out << TableRecord.new(tid, uuid, bsnap, sid, name, path, esnap)
          {ep, true}
        end
        ni < 0 ? {nil, i} : {out, ni}
      end

      private def self.parse_columns(ptr : Pointer(UInt8), i : Int32, len : Int32) : {Array(ColumnRecord)?, Int32}
        out = Array(ColumnRecord).new
        ni = parse_array(ptr, i, len) do |pos|
          cid = MISSING; bsnap = MISSING; esnap : Int64? = nil; tid = MISSING; corder = -1
          cname = ""; ctype = ""; nullable : Bool? = nil; init_def : String? = nil
          ep = parse_object(ptr, pos, len) do |ks, klen, vp|
            if FastJson.match_key?(ptr, ks, klen, "column_id")
              res = FastJson.read_i64(ptr, vp, len); next {vp, false} unless res; cid, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "begin_snapshot")
              res = FastJson.read_i64(ptr, vp, len); next {vp, false} unless res; bsnap, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "end_snapshot")
              v, np, ok = FastJson.read_nullable_i64(ptr, vp, len); next {vp, false} unless ok; esnap = v; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "table_id")
              res = FastJson.read_i64(ptr, vp, len); next {vp, false} unless res; tid, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "column_order")
              res = FastJson.read_i64(ptr, vp, len); next {vp, false} unless res; v, np = res; corder = v.to_i32; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "column_name")
              res = FastJson.read_string(ptr, vp, len); next {vp, false} unless res; cname, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "column_type")
              res = FastJson.read_string(ptr, vp, len); next {vp, false} unless res; ctype, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "nullable")
              res = FastJson.read_bool(ptr, vp, len); next {vp, false} unless res; nullable, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "initial_default")
              s, np, ok = FastJson.read_nullable_string(ptr, vp, len); next {vp, false} unless ok; init_def = s; {np, true}
            else
              {vp, false}
            end
          end
          next {pos, false} if ep < 0
          next {pos, false} if nullable.nil? || corder < 0 || cid == MISSING || bsnap == MISSING || tid == MISSING || cname.empty? || ctype.empty?
          out << ColumnRecord.new(cid, bsnap, tid, corder, cname, ctype, nullable, init_def, esnap)
          {ep, true}
        end
        ni < 0 ? {nil, i} : {out, ni}
      end

      private def self.parse_data_files(ptr : Pointer(UInt8), i : Int32, len : Int32) : {Array(DataFileRecord)?, Int32}
        out = Array(DataFileRecord).new
        ni = parse_array(ptr, i, len) do |pos|
          dfid = MISSING; tid = MISSING; bsnap = MISSING; esnap : Int64? = nil
          forder = MISSING; path = ""; fmt = ""; rcnt = MISSING; fsize = MISSING; rstart = MISSING
          ep = parse_object(ptr, pos, len) do |ks, klen, vp|
            if FastJson.match_key?(ptr, ks, klen, "data_file_id")
              res = FastJson.read_i64(ptr, vp, len); next {vp, false} unless res; dfid, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "table_id")
              res = FastJson.read_i64(ptr, vp, len); next {vp, false} unless res; tid, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "begin_snapshot")
              res = FastJson.read_i64(ptr, vp, len); next {vp, false} unless res; bsnap, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "end_snapshot")
              v, np, ok = FastJson.read_nullable_i64(ptr, vp, len); next {vp, false} unless ok; esnap = v; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "file_order")
              res = FastJson.read_i64(ptr, vp, len); next {vp, false} unless res; forder, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "path")
              res = FastJson.read_string(ptr, vp, len); next {vp, false} unless res; path, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "file_format")
              res = FastJson.read_string(ptr, vp, len); next {vp, false} unless res; fmt, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "record_count")
              res = FastJson.read_i64(ptr, vp, len); next {vp, false} unless res; rcnt, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "file_size_bytes")
              res = FastJson.read_i64(ptr, vp, len); next {vp, false} unless res; fsize, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "row_id_start")
              res = FastJson.read_i64(ptr, vp, len); next {vp, false} unless res; rstart, np = res; {np, true}
            else
              {vp, false}
            end
          end
          next {pos, false} if ep < 0
          next {pos, false} if dfid == MISSING || tid == MISSING || bsnap == MISSING || forder == MISSING || rcnt == MISSING || fsize == MISSING || rstart == MISSING || path.empty? || fmt.empty?
          out << DataFileRecord.new(dfid, tid, bsnap, forder, path, rcnt, fsize, rstart, fmt, esnap)
          {ep, true}
        end
        ni < 0 ? {nil, i} : {out, ni}
      end

      private def self.parse_delete_files(ptr : Pointer(UInt8), i : Int32, len : Int32) : {Array(DeleteFileRecord)?, Int32}
        out = Array(DeleteFileRecord).new
        ni = parse_array(ptr, i, len) do |pos|
          delid = MISSING; tid = MISSING; bsnap = MISSING; esnap : Int64? = nil
          dfid = MISSING; path = ""; dcnt = MISSING; fsize = MISSING
          ep = parse_object(ptr, pos, len) do |ks, klen, vp|
            if FastJson.match_key?(ptr, ks, klen, "delete_file_id")
              res = FastJson.read_i64(ptr, vp, len); next {vp, false} unless res; delid, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "table_id")
              res = FastJson.read_i64(ptr, vp, len); next {vp, false} unless res; tid, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "begin_snapshot")
              res = FastJson.read_i64(ptr, vp, len); next {vp, false} unless res; bsnap, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "end_snapshot")
              v, np, ok = FastJson.read_nullable_i64(ptr, vp, len); next {vp, false} unless ok; esnap = v; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "data_file_id")
              res = FastJson.read_i64(ptr, vp, len); next {vp, false} unless res; dfid, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "path")
              res = FastJson.read_string(ptr, vp, len); next {vp, false} unless res; path, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "delete_count")
              res = FastJson.read_i64(ptr, vp, len); next {vp, false} unless res; dcnt, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "file_size_bytes")
              res = FastJson.read_i64(ptr, vp, len); next {vp, false} unless res; fsize, np = res; {np, true}
            else
              {vp, false}
            end
          end
          next {pos, false} if ep < 0
          next {pos, false} if delid == MISSING || tid == MISSING || bsnap == MISSING || dfid == MISSING || dcnt == MISSING || fsize == MISSING || path.empty?
          out << DeleteFileRecord.new(delid, tid, bsnap, dfid, path, dcnt, fsize, esnap)
          {ep, true}
        end
        ni < 0 ? {nil, i} : {out, ni}
      end

      private def self.parse_file_column_stats(ptr : Pointer(UInt8), i : Int32, len : Int32) : {Array(FileColumnStats)?, Int32}
        out = Array(FileColumnStats).new
        ni = parse_array(ptr, i, len) do |pos|
          dfid = MISSING; tid = MISSING; cid = MISSING; vcnt = MISSING; ncnt = MISSING
          min_v : String? = nil; max_v : String? = nil
          ep = parse_object(ptr, pos, len) do |ks, klen, vp|
            if FastJson.match_key?(ptr, ks, klen, "data_file_id")
              res = FastJson.read_i64(ptr, vp, len); next {vp, false} unless res; dfid, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "table_id")
              res = FastJson.read_i64(ptr, vp, len); next {vp, false} unless res; tid, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "column_id")
              res = FastJson.read_i64(ptr, vp, len); next {vp, false} unless res; cid, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "value_count")
              res = FastJson.read_i64(ptr, vp, len); next {vp, false} unless res; vcnt, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "null_count")
              res = FastJson.read_i64(ptr, vp, len); next {vp, false} unless res; ncnt, np = res; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "min_value")
              s, np, ok = FastJson.read_nullable_string(ptr, vp, len); next {vp, false} unless ok; min_v = s; {np, true}
            elsif FastJson.match_key?(ptr, ks, klen, "max_value")
              s, np, ok = FastJson.read_nullable_string(ptr, vp, len); next {vp, false} unless ok; max_v = s; {np, true}
            else
              {vp, false}
            end
          end
          next {pos, false} if ep < 0
          next {pos, false} if dfid == MISSING || tid == MISSING || cid == MISSING || vcnt == MISSING || ncnt == MISSING
          out << FileColumnStats.new(dfid, tid, cid, vcnt, ncnt, min_v, max_v)
          {ep, true}
        end
        ni < 0 ? {nil, i} : {out, ni}
      end

      # Returns an isolated copy of this `MetadataState` with duplicated table arrays
      # so speculative transaction mutations can be rolled back cleanly on error.
      def deep_copy : MetadataState
        MetadataState.new(
          snapshots: @snapshots.dup,
          schemas: @schemas.dup,
          tables: @tables.dup,
          columns: @columns.dup,
          data_files: @data_files.dup,
          delete_files: @delete_files.dup,
          file_column_stats: @file_column_stats.dup,
        )
      end
    end

    # Pluggable transactional metadata backend for `Arrow::DuckLake::Catalog`.
    #
    # Implementations synchronize reads and writes via `#read_lock_mutex` and supply
    # `#current_state_unlocked` / `#commit_state_unlocked`. Built-in implementations
    # include `MemoryMetadataStore` and `ObjectStoreMetadataStore`.
    #
    # ```
    # meta = Arrow::DuckLake::MemoryMetadataStore.new
    # snap_id = meta.read_state(&.current_snapshot.snapshot_id)
    # ```
    module MetadataStore
      # Returns the `Sync::RWLock` guarding concurrent reads and transactions.
      abstract def read_lock_mutex : Sync::RWLock
      # Returns the current committed `MetadataState` (caller must hold `#read_lock_mutex`).
      abstract def current_state_unlocked : MetadataState
      # Persists and activates `state` as the new committed state (caller must hold write lock).
      abstract def commit_state_unlocked(state : MetadataState) : Nil

      # Executes the block under a shared read lock, yielding the current `MetadataState`.
      def read_state(&)
        read_lock_mutex.read { yield current_state_unlocked }
      end

      # Executes the block under an exclusive write lock on a `MetadataState#deep_copy`,
      # committing the modified copy only if the block completes without raising.
      def transact(&)
        read_lock_mutex.write do
          working = current_state_unlocked.deep_copy
          result = yield working
          commit_state_unlocked(working)
          result
        end
      end

      # Refreshes cached metadata from durable storage, if backed by an external store.
      def reload : Nil
      end
    end

    # Thread-safe in-memory DuckLake metadata store with atomic rollback on exception.
    #
    # ```
    # store = ObjectStore::MemoryObjectStore.new
    # meta = Arrow::DuckLake::MemoryMetadataStore.new
    # catalog = Arrow::DuckLake::Catalog.new(store, "warehouse", meta)
    # ```
    class MemoryMetadataStore
      include MetadataStore

      @mutex = Sync::RWLock.new
      @state : MetadataState

      # Creates an in-memory metadata store initialized with `state`.
      def initialize(@state : MetadataState = MetadataState.new)
      end

      # Returns the internal `Sync::RWLock` synchronizing reads and writes.
      def read_lock_mutex : Sync::RWLock
        @mutex
      end

      # Returns the in-memory `MetadataState` (caller must hold `#read_lock_mutex`).
      def current_state_unlocked : MetadataState
        @state
      end

      # Atomically swaps the committed in-memory `MetadataState` (caller must hold write lock).
      def commit_state_unlocked(state : MetadataState) : Nil
        @state = state
      end
    end

    # JSON-checkpointed `ObjectStore`-backed DuckLake metadata store.
    # Persists all 7 normalized relational tables atomically on every committed
    # transaction and reloads cleanly across restarts.
    #
    # Each commit creates the next numbered metadata file next to `metadata_path`
    # with `ObjectStore#put_if_absent`, so independent catalogs and processes never
    # overwrite each other: whoever loses the race reloads and runs its transaction
    # again. Most files only hold what changed since an earlier version, see
    # `MetadataChain`. `metadata_path` itself only points at a recent version (or
    # holds the whole state of a catalog that was never committed to in this layout).
    # Versions that no recent version needs are reduced to small markers, which must
    # be kept.
    #
    # ```
    # store = ObjectStore::MemoryObjectStore.new
    # meta = Arrow::DuckLake::ObjectStoreMetadataStore.new(store, "warehouse/ducklake_metadata.json")
    # catalog = Arrow::DuckLake::Catalog.new(store, "warehouse", meta)
    # ```
    class ObjectStoreMetadataStore
      include MetadataStore

      # Backing `ObjectStore` storing the serialized metadata JSON checkpoint.
      getter store : ::ObjectStore
      # Object-store path of the JSON metadata file.
      getter metadata_path : String

      # Raised when another writer created the next metadata version first.
      private class VersionConflictError < ConflictError
      end

      # Attempts per transaction before a `ConflictError` reaches the caller.
      private MAX_ATTEMPTS = 100
      # Number of recent versions kept in full for readers that are still loading them.
      private KEPT_VERSIONS = 5
      private SUPERSEDED    = %({"superseded":true})

      @mutex = Sync::RWLock.new
      @state : MetadataState
      @chain : MetadataChain

      # Opens or initializes a JSON metadata checkpoint at `metadata_path` in `store`.
      def initialize(
        @store : ::ObjectStore,
        @metadata_path : String = "ducklake_metadata.json",
      )
        @state, @chain = load_or_init(nil, nil)
      end

      # Returns the internal `Sync::RWLock` synchronizing reads and writes.
      def read_lock_mutex : Sync::RWLock
        @mutex
      end

      # Returns the currently loaded `MetadataState` (caller must hold `#read_lock_mutex`).
      def current_state_unlocked : MetadataState
        @state
      end

      # Runs the block on a copy of the latest state and commits it, repeating the
      # block on the newer state whenever another writer committed first.
      def transact(&)
        read_lock_mutex.write do
          attempt = 0
          loop do
            working = current_state_unlocked.deep_copy
            result = yield working
            begin
              commit_state_unlocked(working)
              break result
            rescue ex : VersionConflictError
              attempt += 1
              raise ex if attempt >= MAX_ATTEMPTS
              sleep Random.rand(Math.min(attempt, 20) + 1).milliseconds if attempt > 1
              @state, @chain = load_or_init(@chain, @state)
            end
          end
        end
      end

      # Persists `state` as the next metadata version and updates the in-memory copy.
      # Raises `ConflictError` if another writer already committed that version.
      def commit_state_unlocked(state : MetadataState) : Nil
        version = @chain.entries.last.version + 1
        chain, content = @chain.commit(version, @state, state)
        json = String.build(4096) { |io| content.to_json(io) }.to_slice
        path = version_path(version)
        unless created?(path, json)
          raise VersionConflictError.new("DuckLake metadata version #{version} was committed concurrently")
        end
        @state = state
        @chain = chain
        publish(version)
      end

      # Writes a new metadata file. Returns `false` if there is one of another writer.
      private def created?(path : String, json : Bytes) : Bool
        failure = nil
        begin
          return true if @store.put_if_absent(path, json)
        rescue ex : ::ObjectStore::Error | IO::Error
          failure = ex
        end
        # A store may report failure for a write that did succeed, e.g. after a retry.
        begin
          found = @store.get_if_exists(path)
        rescue ex : ::ObjectStore::Error | IO::Error
          raise CommitUnknownError.new("The object store failed during a DuckLake commit, so the change may or may not exist: #{ex.message}", cause: ex)
        end
        return true if found == json
        raise StorageError.new("DuckLake cannot write metadata file #{path.inspect}: #{failure.message}", cause: failure) if failure && found.nil?
        false
      end

      # Reloads the latest metadata state from `#store` under a write lock.
      def reload : Nil
        @mutex.write do
          @state, @chain = load_or_init(@chain, @state)
        end
      end

      # :nodoc:
      #
      # Returns the partly written metadata files that killed writers left behind.
      def temporary_files : Array(String)
        directory, _, name = @metadata_path.rpartition('/')
        names = /\A#{Regex.escape(name.rchop(".json"))}(\.v\d+)?(\.json)?\z/
        # absolute paths in the root directory
        directory = "/" if directory.empty? && @metadata_path.starts_with?('/')
        Leftovers.temporary_files(@store, directory, names, deep: false)
      end

      # The commit is durable already; these only speed up and shrink later loads.
      private def publish(version : Int64) : Nil
        @store.put(@metadata_path, %({"metadata_version":#{version}}).to_slice)
        MetadataChain.superseded_by(version - KEPT_VERSIONS).each do |old|
          @store.put(version_path(old), SUPERSEDED.to_slice)
        end
      rescue ::ObjectStore::Error | IO::Error
      end

      private def version_path(version : Int64) : String
        "#{@metadata_path.rchop(".json")}.v#{version.to_s.rjust(20, '0')}.json"
      end

      # Returns the latest version. `known` is the version that was loaded before, with `state`.
      private def load_or_init(known : MetadataChain?, state : MetadataState?) : {MetadataState, MetadataChain}
        DuckLake.storing("load the metadata at #{@metadata_path.inspect}") { find_or_init(known, state) }
      end

      private def find_or_init(known : MetadataChain?, state : MetadataState?) : {MetadataState, MetadataChain}
        base = @store.get_if_exists(@metadata_path)
        version = Math.max(base.try { |raw| pointer_version(raw) } || 0_i64, known.try(&.entries.last.version) || 0_i64)
        loop do
          while @store.exists?(version_path(version + 1))
            version += 1
          end
          break if version == 0
          return {state, known} if state && known && known.entries.last.version == version
          chain = load_chain(version, known)
          if chain
            state = chain.state
            state.validate!
            return {state, chain}
          end
          # Superseded meanwhile, so there is a newer one.
          unless @store.exists?(version_path(version + 1))
            raise DuckLakeError.new("DuckLake metadata version #{version + 1} is missing")
          end
        end
        if base
          initial = MetadataState.from_json_bytes(base)
        else
          initial = MetadataState.new
          return find_or_init(known, nil) unless @store.put_if_absent(@metadata_path, initial.to_json.to_slice)
        end
        {initial, MetadataChain.new([MetadataChain::Entry.new(0_i64, initial)])}
      end

      # Reads the files that make up `version`, except those that `known` has. Returns `nil` if
      # one of them was superseded.
      private def load_chain(version : Int64, known : MetadataChain?) : MetadataChain?
        entries = [] of MetadataChain::Entry
        loop do
          if prefix = known.try(&.prefix(version))
            return MetadataChain.new(prefix + entries.reverse!)
          end
          raw = @store.get_if_exists(version_path(version)) || raise DuckLakeError.new("DuckLake metadata version #{version} is missing")
          return if raw == SUPERSEDED.to_slice
          unless MetadataDelta.json?(raw)
            entries << MetadataChain::Entry.new(version, MetadataState.from_json_bytes(raw))
            return MetadataChain.new(entries.reverse!)
          end
          delta = MetadataDelta.parse(raw)
          entries << MetadataChain::Entry.new(version, delta)
          unless 0 < delta.base < version
            raise DuckLakeError.new("Invalid DuckLake metadata: version #{version} starts from version #{delta.base}")
          end
          version = delta.base
        end
      end

      private def pointer_version(raw : Bytes) : Int64?
        return if raw.size > 64
        parsed = JSON.parse(String.new(raw)).as_h?
        parsed.try(&.["metadata_version"]?).try(&.as_i64?).try { |version| version if version < Int64::MAX }
      rescue JSON::ParseException
        nil
      end
    end

    # Pure Arrow `Schema` and `RecordBatch` builders for all 7 DuckLake normalized
    # catalog metadata tables:
    # - `ducklake_snapshot`
    # - `ducklake_schema`
    # - `ducklake_table`
    # - `ducklake_column`
    # - `ducklake_data_file`
    # - `ducklake_delete_file`
    # - `ducklake_file_column_stats`
    #
    # ```
    # if batch = Arrow::DuckLake::MetadataTables.read_batch(catalog.metadata_store, "ducklake_snapshot", pool: pool)
    #   begin
    #     puts "snapshots: #{batch.row_count}"
    #   ensure
    #     batch.release
    #   end
    # end
    # ```
    module MetadataTables
      extend self

      # Names of all 7 normalized DuckLake system metadata tables.
      TABLE_NAMES = [
        "ducklake_snapshot",
        "ducklake_schema",
        "ducklake_table",
        "ducklake_column",
        "ducklake_data_file",
        "ducklake_delete_file",
        "ducklake_file_column_stats",
      ]

      # Returns the `Arrow::Schema` for the named DuckLake metadata table (case-insensitive).
      # Raises `NotFoundError` if `name` is not one of `TABLE_NAMES`.
      def schema_for(name : String) : Arrow::Schema
        case name.downcase
        when "ducklake_snapshot"          then snapshot_schema
        when "ducklake_schema"            then schema_schema
        when "ducklake_table"             then table_schema
        when "ducklake_column"            then column_schema
        when "ducklake_data_file"         then data_file_schema
        when "ducklake_delete_file"       then delete_file_schema
        when "ducklake_file_column_stats" then file_column_stats_schema
        else
          raise NotFoundError.new("Unknown DuckLake metadata table: #{name.inspect}")
        end
      end

      # Materializes all rows of the named DuckLake metadata table from `metadata_store`
      # as an `Arrow::RecordBatch`, or returns `nil` when the table is empty.
      # Caller owns and must call `#release` on the returned batch.
      #
      # ```
      # if batch = Arrow::DuckLake::MetadataTables.read_batch(catalog.metadata_store, "ducklake_table", pool: pool)
      #   puts batch.row_count
      #   batch.release
      # end
      # ```
      def read_batch(
        metadata_store : MetadataStore,
        name : String,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Arrow::RecordBatch?
        case name.downcase
        when "ducklake_snapshot"
          rows = metadata_store.read_state(&.snapshots.dup)
          return nil if rows.empty?
          build_batch(snapshot_schema, pool) do |p|
            [
              Arrow::Int64Array.from_values(rows.map(&.snapshot_id), pool: p),
              Arrow::Int64Array.from_values(rows.map(&.snapshot_time), pool: p),
              Arrow::Int64Array.from_values(rows.map(&.schema_version), pool: p),
              Arrow::Int64Array.from_values(rows.map(&.next_catalog_id), pool: p),
              Arrow::Int64Array.from_values(rows.map(&.next_file_id), pool: p),
            ] of Arrow::ColumnArray
          end
        when "ducklake_schema"
          rows = metadata_store.read_state(&.schemas.dup)
          return nil if rows.empty?
          build_batch(schema_schema, pool) do |p|
            [
              Arrow::Int64Array.from_values(rows.map(&.schema_id), pool: p),
              Arrow::Utf8ViewArray.from_values(rows.map(&.schema_uuid), pool: p),
              Arrow::Int64Array.from_values(rows.map(&.begin_snapshot), pool: p),
              Arrow::Int64Array.from_nullable(rows.map(&.end_snapshot), pool: p),
              Arrow::Utf8ViewArray.from_values(rows.map(&.schema_name), pool: p),
              Arrow::Utf8ViewArray.from_values(rows.map(&.path), pool: p),
            ] of Arrow::ColumnArray
          end
        when "ducklake_table"
          rows = metadata_store.read_state(&.tables.dup)
          return nil if rows.empty?
          build_batch(table_schema, pool) do |p|
            [
              Arrow::Int64Array.from_values(rows.map(&.table_id), pool: p),
              Arrow::Utf8ViewArray.from_values(rows.map(&.table_uuid), pool: p),
              Arrow::Int64Array.from_values(rows.map(&.begin_snapshot), pool: p),
              Arrow::Int64Array.from_nullable(rows.map(&.end_snapshot), pool: p),
              Arrow::Int64Array.from_values(rows.map(&.schema_id), pool: p),
              Arrow::Utf8ViewArray.from_values(rows.map(&.table_name), pool: p),
              Arrow::Utf8ViewArray.from_values(rows.map(&.path), pool: p),
            ] of Arrow::ColumnArray
          end
        when "ducklake_column"
          rows = metadata_store.read_state(&.columns.dup)
          return nil if rows.empty?
          build_batch(column_schema, pool) do |p|
            [
              Arrow::Int64Array.from_values(rows.map(&.column_id), pool: p),
              Arrow::Int64Array.from_values(rows.map(&.begin_snapshot), pool: p),
              Arrow::Int64Array.from_nullable(rows.map(&.end_snapshot), pool: p),
              Arrow::Int64Array.from_values(rows.map(&.table_id), pool: p),
              Arrow::Int32Array.from_values(rows.map(&.column_order), pool: p),
              Arrow::Utf8ViewArray.from_values(rows.map(&.column_name), pool: p),
              Arrow::Utf8ViewArray.from_values(rows.map(&.column_type), pool: p),
              Arrow::BooleanArray.from_values(rows.map(&.nullable?), pool: p),
              Arrow::Utf8ViewArray.from_nullable(rows.map(&.initial_default), pool: p),
            ] of Arrow::ColumnArray
          end
        when "ducklake_data_file"
          rows = metadata_store.read_state(&.data_files.dup)
          return nil if rows.empty?
          build_batch(data_file_schema, pool) do |p|
            [
              Arrow::Int64Array.from_values(rows.map(&.data_file_id), pool: p),
              Arrow::Int64Array.from_values(rows.map(&.table_id), pool: p),
              Arrow::Int64Array.from_values(rows.map(&.begin_snapshot), pool: p),
              Arrow::Int64Array.from_nullable(rows.map(&.end_snapshot), pool: p),
              Arrow::Int64Array.from_values(rows.map(&.file_order), pool: p),
              Arrow::Utf8ViewArray.from_values(rows.map(&.path), pool: p),
              Arrow::Utf8ViewArray.from_values(rows.map(&.file_format), pool: p),
              Arrow::Int64Array.from_values(rows.map(&.record_count), pool: p),
              Arrow::Int64Array.from_values(rows.map(&.file_size_bytes), pool: p),
              Arrow::Int64Array.from_values(rows.map(&.row_id_start), pool: p),
            ] of Arrow::ColumnArray
          end
        when "ducklake_delete_file"
          rows = metadata_store.read_state(&.delete_files.dup)
          return nil if rows.empty?
          build_batch(delete_file_schema, pool) do |p|
            [
              Arrow::Int64Array.from_values(rows.map(&.delete_file_id), pool: p),
              Arrow::Int64Array.from_values(rows.map(&.table_id), pool: p),
              Arrow::Int64Array.from_values(rows.map(&.begin_snapshot), pool: p),
              Arrow::Int64Array.from_nullable(rows.map(&.end_snapshot), pool: p),
              Arrow::Int64Array.from_values(rows.map(&.data_file_id), pool: p),
              Arrow::Utf8ViewArray.from_values(rows.map(&.path), pool: p),
              Arrow::Int64Array.from_values(rows.map(&.delete_count), pool: p),
              Arrow::Int64Array.from_values(rows.map(&.file_size_bytes), pool: p),
            ] of Arrow::ColumnArray
          end
        when "ducklake_file_column_stats"
          rows = metadata_store.read_state(&.file_column_stats.dup)
          return nil if rows.empty?
          build_batch(file_column_stats_schema, pool) do |p|
            [
              Arrow::Int64Array.from_values(rows.map(&.data_file_id), pool: p),
              Arrow::Int64Array.from_values(rows.map(&.table_id), pool: p),
              Arrow::Int64Array.from_values(rows.map(&.column_id), pool: p),
              Arrow::Int64Array.from_values(rows.map(&.value_count), pool: p),
              Arrow::Int64Array.from_values(rows.map(&.null_count), pool: p),
              Arrow::Utf8ViewArray.from_nullable(rows.map(&.min_value), pool: p),
              Arrow::Utf8ViewArray.from_nullable(rows.map(&.max_value), pool: p),
            ] of Arrow::ColumnArray
          end
        else
          raise NotFoundError.new("Unknown DuckLake metadata table: #{name.inspect}")
        end
      end

      # Returns the `Arrow::Schema` for `ducklake_snapshot`.
      def snapshot_schema : Arrow::Schema
        Arrow::Schema.new([
          Arrow::Field.new("snapshot_id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("snapshot_time", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("schema_version", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("next_catalog_id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("next_file_id", Arrow::DataType.int64, nullable: false),
        ])
      end

      # Returns the `Arrow::Schema` for `ducklake_schema`.
      def schema_schema : Arrow::Schema
        Arrow::Schema.new([
          Arrow::Field.new("schema_id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("schema_uuid", Arrow::DataType.utf8_view, nullable: false),
          Arrow::Field.new("begin_snapshot", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("end_snapshot", Arrow::DataType.int64, nullable: true),
          Arrow::Field.new("schema_name", Arrow::DataType.utf8_view, nullable: false),
          Arrow::Field.new("path", Arrow::DataType.utf8_view, nullable: false),
        ])
      end

      # Returns the `Arrow::Schema` for `ducklake_table`.
      def table_schema : Arrow::Schema
        Arrow::Schema.new([
          Arrow::Field.new("table_id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("table_uuid", Arrow::DataType.utf8_view, nullable: false),
          Arrow::Field.new("begin_snapshot", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("end_snapshot", Arrow::DataType.int64, nullable: true),
          Arrow::Field.new("schema_id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("table_name", Arrow::DataType.utf8_view, nullable: false),
          Arrow::Field.new("path", Arrow::DataType.utf8_view, nullable: false),
        ])
      end

      # Returns the `Arrow::Schema` for `ducklake_column`.
      def column_schema : Arrow::Schema
        Arrow::Schema.new([
          Arrow::Field.new("column_id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("begin_snapshot", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("end_snapshot", Arrow::DataType.int64, nullable: true),
          Arrow::Field.new("table_id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("column_order", Arrow::DataType.int32, nullable: false),
          Arrow::Field.new("column_name", Arrow::DataType.utf8_view, nullable: false),
          Arrow::Field.new("column_type", Arrow::DataType.utf8_view, nullable: false),
          Arrow::Field.new("nullable", Arrow::DataType.boolean, nullable: false),
          Arrow::Field.new("initial_default", Arrow::DataType.utf8_view, nullable: true),
        ])
      end

      # Returns the `Arrow::Schema` for `ducklake_data_file`.
      def data_file_schema : Arrow::Schema
        Arrow::Schema.new([
          Arrow::Field.new("data_file_id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("table_id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("begin_snapshot", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("end_snapshot", Arrow::DataType.int64, nullable: true),
          Arrow::Field.new("file_order", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("path", Arrow::DataType.utf8_view, nullable: false),
          Arrow::Field.new("file_format", Arrow::DataType.utf8_view, nullable: false),
          Arrow::Field.new("record_count", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("file_size_bytes", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("row_id_start", Arrow::DataType.int64, nullable: false),
        ])
      end

      # Returns the `Arrow::Schema` for `ducklake_delete_file`.
      def delete_file_schema : Arrow::Schema
        Arrow::Schema.new([
          Arrow::Field.new("delete_file_id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("table_id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("begin_snapshot", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("end_snapshot", Arrow::DataType.int64, nullable: true),
          Arrow::Field.new("data_file_id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("path", Arrow::DataType.utf8_view, nullable: false),
          Arrow::Field.new("delete_count", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("file_size_bytes", Arrow::DataType.int64, nullable: false),
        ])
      end

      # Returns the `Arrow::Schema` for `ducklake_file_column_stats`.
      def file_column_stats_schema : Arrow::Schema
        Arrow::Schema.new([
          Arrow::Field.new("data_file_id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("table_id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("column_id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("value_count", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("null_count", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("min_value", Arrow::DataType.utf8_view, nullable: true),
          Arrow::Field.new("max_value", Arrow::DataType.utf8_view, nullable: true),
        ])
      end

      private def build_batch(
        schema : Arrow::Schema,
        pool : Arrow::MemoryPool,
        & : Arrow::MemoryPool -> Array(Arrow::ColumnArray)
      ) : Arrow::RecordBatch
        cols = yield pool
        begin
          Arrow::RecordBatch.new(schema, cols)
        rescue ex
          cols.each(&.release)
          raise ex
        end
      end
    end
  end
end
