module Arrow
  module DuckLake
    # Point-in-time catalog transaction record stored in `ducklake_snapshot`.
    # Tracks monotonic `snapshot_id`, creation timestamp (`snapshot_time` in Unix
    # epoch milliseconds), `schema_version`, and next catalog/file ID sequences.
    struct Snapshot
      include JSON::Serializable

      getter snapshot_id : Int64
      getter snapshot_time : Int64
      getter schema_version : Int64
      getter next_catalog_id : Int64
      getter next_file_id : Int64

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
    struct SchemaRecord
      include JSON::Serializable

      getter schema_id : Int64
      getter schema_uuid : String
      getter begin_snapshot : Int64
      property end_snapshot : Int64?
      getter schema_name : String
      getter path : String

      def initialize(
        @schema_id : Int64,
        @schema_uuid : String,
        @begin_snapshot : Int64,
        @schema_name : String,
        @path : String,
        @end_snapshot : Int64? = nil,
      )
      end

      def visible_at?(snapshot_id : Int64) : Bool
        @begin_snapshot <= snapshot_id && (@end_snapshot.nil? || @end_snapshot.not_nil! > snapshot_id)
      end
    end

    # Logical table definition record stored in `ducklake_table`, scoped to a
    # `schema_id` and valid across `[begin_snapshot, end_snapshot)`.
    struct TableRecord
      include JSON::Serializable

      getter table_id : Int64
      getter table_uuid : String
      getter begin_snapshot : Int64
      property end_snapshot : Int64?
      getter schema_id : Int64
      getter table_name : String
      getter path : String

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

      def visible_at?(snapshot_id : Int64) : Bool
        @begin_snapshot <= snapshot_id && (@end_snapshot.nil? || @end_snapshot.not_nil! > snapshot_id)
      end
    end

    # Versioned column definition record stored in `ducklake_column`.
    # Preserves a permanent `column_id` across renames so older Parquet files and
    # `FileColumnStats` remain aligned across schema evolution.
    struct ColumnRecord
      include JSON::Serializable

      getter column_id : Int64
      getter begin_snapshot : Int64
      property end_snapshot : Int64?
      getter table_id : Int64
      getter column_order : Int32
      getter column_name : String
      getter column_type : String
      getter? nullable : Bool
      getter initial_default : String?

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

      def visible_at?(snapshot_id : Int64) : Bool
        @begin_snapshot <= snapshot_id && (@end_snapshot.nil? || @end_snapshot.not_nil! > snapshot_id)
      end

      def to_arrow_field : Arrow::Field
        Arrow::Field.new(@column_name, Types.to_arrow_type(@column_type), nullable: @nullable)
      end
    end

    # Registered Parquet data file record stored in `ducklake_data_file`, tracking
    # table ownership, snapshot visibility `[begin_snapshot, end_snapshot)`, file
    # ordering, row counts, byte size, and global `row_id_start`.
    struct DataFileRecord
      include JSON::Serializable

      getter data_file_id : Int64
      getter table_id : Int64
      getter begin_snapshot : Int64
      property end_snapshot : Int64?
      getter file_order : Int64
      getter path : String
      getter file_format : String
      getter record_count : Int64
      getter file_size_bytes : Int64
      getter row_id_start : Int64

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

      def visible_at?(snapshot_id : Int64) : Bool
        @begin_snapshot <= snapshot_id && (@end_snapshot.nil? || @end_snapshot.not_nil! > snapshot_id)
      end
    end

    # Registered Parquet positional delete file record stored in
    # `ducklake_delete_file`, linked to a specific `data_file_id` and valid across
    # `[begin_snapshot, end_snapshot)`.
    struct DeleteFileRecord
      include JSON::Serializable

      getter delete_file_id : Int64
      getter table_id : Int64
      getter begin_snapshot : Int64
      property end_snapshot : Int64?
      getter data_file_id : Int64
      getter path : String
      getter delete_count : Int64
      getter file_size_bytes : Int64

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

      def visible_at?(snapshot_id : Int64) : Bool
        @begin_snapshot <= snapshot_id && (@end_snapshot.nil? || @end_snapshot.not_nil! > snapshot_id)
      end
    end

    # Per-file, per-column statistics record stored in `ducklake_file_column_stats`
    # (`value_count`, `null_count`, string-encoded `min_value` and `max_value`)
    # keyed by permanent `column_id` for `FilePruner` predicate pruning.
    struct FileColumnStats
      include JSON::Serializable

      getter data_file_id : Int64
      getter table_id : Int64
      getter column_id : Int64
      getter value_count : Int64
      getter null_count : Int64
      getter min_value : String?
      getter max_value : String?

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
    class MetadataState
      include JSON::Serializable

      property snapshots : Array(Snapshot)
      property schemas : Array(SchemaRecord)
      property tables : Array(TableRecord)
      property columns : Array(ColumnRecord)
      property data_files : Array(DataFileRecord)
      property delete_files : Array(DeleteFileRecord)
      property file_column_stats : Array(FileColumnStats)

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

      def current_snapshot : Snapshot
        @snapshots.last
      end

      private alias FastJson = Arrow::Dataset::FastJson

      # Fast zero-key-allocation byte-pointer JSON parser for `MetadataState`,
      # falling back to `MetadataState.from_json` on any escaped/unusual JSON syntax.
      def self.from_json_bytes(raw : Bytes) : MetadataState
        if parsed = try_parse_fast(raw)
          return parsed
        end
        from_json(String.new(raw))
      end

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
          sid = 0_i64; stime = 0_i64; sver = 0_i64; ncat = 0_i64; nfile = 0_i64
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
          out << Snapshot.new(sid, stime, sver, ncat, nfile)
          {ep, true}
        end
        ni < 0 ? {nil, i} : {out, ni}
      end

      private def self.parse_schemas(ptr : Pointer(UInt8), i : Int32, len : Int32) : {Array(SchemaRecord)?, Int32}
        out = Array(SchemaRecord).new
        ni = parse_array(ptr, i, len) do |pos|
          sid = 0_i64; uuid = ""; bsnap = 0_i64; esnap : Int64? = nil; name = ""; path = ""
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
          out << SchemaRecord.new(sid, uuid, bsnap, name, path, esnap)
          {ep, true}
        end
        ni < 0 ? {nil, i} : {out, ni}
      end

      private def self.parse_tables(ptr : Pointer(UInt8), i : Int32, len : Int32) : {Array(TableRecord)?, Int32}
        out = Array(TableRecord).new
        ni = parse_array(ptr, i, len) do |pos|
          tid = 0_i64; uuid = ""; bsnap = 0_i64; esnap : Int64? = nil; sid = 0_i64; name = ""; path = ""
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
          out << TableRecord.new(tid, uuid, bsnap, sid, name, path, esnap)
          {ep, true}
        end
        ni < 0 ? {nil, i} : {out, ni}
      end

      private def self.parse_columns(ptr : Pointer(UInt8), i : Int32, len : Int32) : {Array(ColumnRecord)?, Int32}
        out = Array(ColumnRecord).new
        ni = parse_array(ptr, i, len) do |pos|
          cid = 0_i64; bsnap = 0_i64; esnap : Int64? = nil; tid = 0_i64; corder = 0
          cname = ""; ctype = ""; nullable = true; init_def : String? = nil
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
          out << ColumnRecord.new(cid, bsnap, tid, corder, cname, ctype, nullable, init_def, esnap)
          {ep, true}
        end
        ni < 0 ? {nil, i} : {out, ni}
      end

      private def self.parse_data_files(ptr : Pointer(UInt8), i : Int32, len : Int32) : {Array(DataFileRecord)?, Int32}
        out = Array(DataFileRecord).new
        ni = parse_array(ptr, i, len) do |pos|
          dfid = 0_i64; tid = 0_i64; bsnap = 0_i64; esnap : Int64? = nil
          forder = 0_i64; path = ""; fmt = "PARQUET"; rcnt = 0_i64; fsize = 0_i64; rstart = 0_i64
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
          out << DataFileRecord.new(dfid, tid, bsnap, forder, path, rcnt, fsize, rstart, fmt, esnap)
          {ep, true}
        end
        ni < 0 ? {nil, i} : {out, ni}
      end

      private def self.parse_delete_files(ptr : Pointer(UInt8), i : Int32, len : Int32) : {Array(DeleteFileRecord)?, Int32}
        out = Array(DeleteFileRecord).new
        ni = parse_array(ptr, i, len) do |pos|
          delid = 0_i64; tid = 0_i64; bsnap = 0_i64; esnap : Int64? = nil
          dfid = 0_i64; path = ""; dcnt = 0_i64; fsize = 0_i64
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
          out << DeleteFileRecord.new(delid, tid, bsnap, dfid, path, dcnt, fsize, esnap)
          {ep, true}
        end
        ni < 0 ? {nil, i} : {out, ni}
      end

      private def self.parse_file_column_stats(ptr : Pointer(UInt8), i : Int32, len : Int32) : {Array(FileColumnStats)?, Int32}
        out = Array(FileColumnStats).new
        ni = parse_array(ptr, i, len) do |pos|
          dfid = 0_i64; tid = 0_i64; cid = 0_i64; vcnt = 0_i64; ncnt = 0_i64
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
          out << FileColumnStats.new(dfid, tid, cid, vcnt, ncnt, min_v, max_v)
          {ep, true}
        end
        ni < 0 ? {nil, i} : {out, ni}
      end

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
    module MetadataStore
      abstract def read_lock_mutex : Sync::RWLock
      abstract def current_state_unlocked : MetadataState
      abstract def commit_state_unlocked(state : MetadataState) : Nil

      def read_state(&)
        read_lock_mutex.read { yield current_state_unlocked }
      end

      def transact(&)
        read_lock_mutex.write do
          working = current_state_unlocked.deep_copy
          result = yield working
          commit_state_unlocked(working)
          result
        end
      end

      def reload : Nil
      end
    end

    # Thread-safe in-memory DuckLake metadata store with atomic rollback on exception.
    class MemoryMetadataStore
      include MetadataStore

      @mutex = Sync::RWLock.new
      @state : MetadataState

      def initialize(@state : MetadataState = MetadataState.new)
      end

      def read_lock_mutex : Sync::RWLock
        @mutex
      end

      def current_state_unlocked : MetadataState
        @state
      end

      def commit_state_unlocked(state : MetadataState) : Nil
        @state = state
      end
    end

    # JSON-checkpointed `ObjectStore`-backed DuckLake metadata store.
    # Persists all 7 normalized relational tables atomically to `metadata_path`
    # on every committed transaction and reloads cleanly across restarts.
    #
    # ```
    # store = ObjectStore::MemoryObjectStore.new
    # meta = Arrow::DuckLake::ObjectStoreMetadataStore.new(store, "warehouse/ducklake_metadata.json")
    # catalog = Arrow::DuckLake::Catalog.new(store, "warehouse", meta)
    # ```
    class ObjectStoreMetadataStore
      include MetadataStore

      getter store : ::ObjectStore
      getter metadata_path : String

      @mutex = Sync::RWLock.new
      @state : MetadataState

      def initialize(
        @store : ::ObjectStore,
        @metadata_path : String = "ducklake_metadata.json",
      )
        @state = load_or_init(@store, @metadata_path)
      end

      def read_lock_mutex : Sync::RWLock
        @mutex
      end

      def current_state_unlocked : MetadataState
        @state
      end

      def commit_state_unlocked(state : MetadataState) : Nil
        json = String.build(4096) { |io| state.to_json(io) }
        @store.put(@metadata_path, json.to_slice)
        @state = state
      end

      def reload : Nil
        @mutex.write do
          @state = load_or_init(@store, @metadata_path)
        end
      end

      private def load_or_init(store : ::ObjectStore, path : String) : MetadataState
        if raw = store.get_if_exists(path)
          MetadataState.from_json_bytes(raw)
        else
          initial = MetadataState.new
          store.put(path, initial.to_json.to_slice)
          initial
        end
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
    module MetadataTables
      extend self

      TABLE_NAMES = [
        "ducklake_snapshot",
        "ducklake_schema",
        "ducklake_table",
        "ducklake_column",
        "ducklake_data_file",
        "ducklake_delete_file",
        "ducklake_file_column_stats",
      ]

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

      def snapshot_schema : Arrow::Schema
        Arrow::Schema.new([
          Arrow::Field.new("snapshot_id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("snapshot_time", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("schema_version", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("next_catalog_id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("next_file_id", Arrow::DataType.int64, nullable: false),
        ])
      end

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
