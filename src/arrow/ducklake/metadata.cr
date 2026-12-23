module Arrow
  module DuckLake
    # Normalized DuckLake metadata table records (DuckLake specification).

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
        i = skip_ws(ptr, 0, len)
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
          i = skip_ws(ptr, i, len)
          return nil if i >= len
          if ptr[i] == '}'.ord.to_u8
            i += 1
            break
          end
          if ptr[i] == ','.ord.to_u8
            i = skip_ws(ptr, i + 1, len)
          end
          ks, ke, i = read_key_span(ptr, i, len)
          return nil if ks < 0
          klen = ke - ks
          i = skip_ws(ptr, i, len)
          return nil unless i < len && ptr[i] == ':'.ord.to_u8
          i = skip_ws(ptr, i + 1, len)
          return nil if i >= len

          if klen == 9 && eq_key?(ptr + ks, "snapshots")
            arr, ni = parse_snapshots(ptr, i, len)
            return nil unless arr
            snapshots = arr
            i = ni
          elsif klen == 7 && eq_key?(ptr + ks, "schemas")
            arr, ni = parse_schemas(ptr, i, len)
            return nil unless arr
            schemas = arr
            i = ni
          elsif klen == 6 && eq_key?(ptr + ks, "tables")
            arr, ni = parse_tables(ptr, i, len)
            return nil unless arr
            tables = arr
            i = ni
          elsif klen == 7 && eq_key?(ptr + ks, "columns")
            arr, ni = parse_columns(ptr, i, len)
            return nil unless arr
            columns = arr
            i = ni
          elsif klen == 10 && eq_key?(ptr + ks, "data_files")
            arr, ni = parse_data_files(ptr, i, len)
            return nil unless arr
            data_files = arr
            i = ni
          elsif klen == 12 && eq_key?(ptr + ks, "delete_files")
            arr, ni = parse_delete_files(ptr, i, len)
            return nil unless arr
            delete_files = arr
            i = ni
          elsif klen == 17 && eq_key?(ptr + ks, "file_column_stats")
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

      @[AlwaysInline]
      private def self.skip_ws(ptr : Pointer(UInt8), i : Int32, len : Int32) : Int32
        while i < len
          b = ptr[i]
          break unless b == ' '.ord.to_u8 || b == '\t'.ord.to_u8 || b == '\n'.ord.to_u8 || b == '\r'.ord.to_u8
          i += 1
        end
        i
      end

      @[AlwaysInline]
      private def self.eq_key?(p : Pointer(UInt8), s : String) : Bool
        Arrow::AlignedLibC.memcmp(p.as(Void*), s.to_unsafe.as(Void*), s.bytesize.to_u64) == 0
      end

      @[AlwaysInline]
      private def self.read_key_span(ptr : Pointer(UInt8), i : Int32, len : Int32) : {Int32, Int32, Int32}
        return {-1, -1, i} unless i < len && ptr[i] == '"'.ord.to_u8
        ks = i + 1
        ke = ks
        while ke < len
          b = ptr[ke]
          return {ks, ke, ke + 1} if b == '"'.ord.to_u8
          return {-1, -1, i} if b == '\\'.ord.to_u8
          ke += 1
        end
        {-1, -1, i}
      end

      @[AlwaysInline]
      private def self.read_str(ptr : Pointer(UInt8), i : Int32, len : Int32) : {String?, Int32}
        return {nil, i} unless i < len && ptr[i] == '"'.ord.to_u8
        s = i + 1
        e = s
        while e < len
          b = ptr[e]
          return {String.new(Bytes.new(ptr + s, e - s)), e + 1} if b == '"'.ord.to_u8
          return {nil, i} if b == '\\'.ord.to_u8 || b < 0x20_u8
          e += 1
        end
        {nil, i}
      end

      @[AlwaysInline]
      private def self.read_nullable_str(ptr : Pointer(UInt8), i : Int32, len : Int32) : {String?, Int32, Bool}
        if i + 4 <= len && ptr[i] == 'n'.ord.to_u8 && eq_key?(ptr + i, "null")
          return {nil, i + 4, true}
        end
        s, ni = read_str(ptr, i, len)
        s ? {s, ni, true} : {nil, i, false}
      end

      @[AlwaysInline]
      private def self.read_i64(ptr : Pointer(UInt8), i : Int32, len : Int32) : {Int64?, Int32}
        p = i
        neg = false
        if p < len && ptr[p] == '-'.ord.to_u8
          neg = true
          p += 1
        end
        start = p
        acc = 0_u64
        while p < len
          b = ptr[p]
          break if b < '0'.ord.to_u8 || b > '9'.ord.to_u8
          return {nil, i} if acc > 922337203685477580_u64
          acc = acc * 10_u64 + (b - '0'.ord.to_u8).to_u64
          p += 1
        end
        return {nil, i} if p == start
        val = if neg
                return {Int64::MIN, p} if acc == 9223372036854775808_u64
                return {nil, i} if acc > 9223372036854775807_u64
                -(acc.to_i64)
              else
                return {nil, i} if acc > 9223372036854775807_u64
                acc.to_i64
              end
        {val, p}
      end

      @[AlwaysInline]
      private def self.read_nullable_i64(ptr : Pointer(UInt8), i : Int32, len : Int32) : {Int64?, Int32, Bool}
        if i + 4 <= len && ptr[i] == 'n'.ord.to_u8 && eq_key?(ptr + i, "null")
          return {nil, i + 4, true}
        end
        v, ni = read_i64(ptr, i, len)
        v ? {v, ni, true} : {nil, i, false}
      end

      @[AlwaysInline]
      private def self.read_bool(ptr : Pointer(UInt8), i : Int32, len : Int32) : {Bool?, Int32}
        if i + 4 <= len && eq_key?(ptr + i, "true")
          {true, i + 4}
        elsif i + 5 <= len && eq_key?(ptr + i, "false")
          {false, i + 5}
        else
          {nil, i}
        end
      end

      private def self.parse_array(ptr : Pointer(UInt8), i : Int32, len : Int32, & : Int32 -> {Int32, Bool}) : Int32
        return -1 unless i < len && ptr[i] == '['.ord.to_u8
        i = skip_ws(ptr, i + 1, len)
        return -1 if i >= len
        return i + 1 if ptr[i] == ']'.ord.to_u8
        loop do
          ni, ok = yield i
          return -1 unless ok
          i = skip_ws(ptr, ni, len)
          return -1 if i >= len
          if ptr[i] == ','.ord.to_u8
            i = skip_ws(ptr, i + 1, len)
          elsif ptr[i] == ']'.ord.to_u8
            return i + 1
          else
            return -1
          end
        end
      end

      private def self.parse_object(ptr : Pointer(UInt8), i : Int32, len : Int32, & : Int32, Int32, Int32 -> {Int32, Bool}) : Int32
        return -1 unless i < len && ptr[i] == '{'.ord.to_u8
        i = skip_ws(ptr, i + 1, len)
        return -1 if i >= len
        return i + 1 if ptr[i] == '}'.ord.to_u8
        loop do
          ks, ke, i = read_key_span(ptr, i, len)
          return -1 if ks < 0
          i = skip_ws(ptr, i, len)
          return -1 unless i < len && ptr[i] == ':'.ord.to_u8
          i = skip_ws(ptr, i + 1, len)
          return -1 if i >= len
          ni, ok = yield ks, ke - ks, i
          return -1 unless ok
          i = skip_ws(ptr, ni, len)
          return -1 if i >= len
          if ptr[i] == ','.ord.to_u8
            i = skip_ws(ptr, i + 1, len)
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
            v, np = read_i64(ptr, vp, len)
            next {vp, false} unless v
            if klen == 11 && eq_key?(ptr + ks, "snapshot_id")
              sid = v
            elsif klen == 13 && eq_key?(ptr + ks, "snapshot_time")
              stime = v
            elsif klen == 14 && eq_key?(ptr + ks, "schema_version")
              sver = v
            elsif klen == 15 && eq_key?(ptr + ks, "next_catalog_id")
              ncat = v
            elsif klen == 12 && eq_key?(ptr + ks, "next_file_id")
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
            if klen == 9 && eq_key?(ptr + ks, "schema_id")
              v, np = read_i64(ptr, vp, len); next {vp, false} unless v; sid = v; {np, true}
            elsif klen == 11 && eq_key?(ptr + ks, "schema_uuid")
              s, np = read_str(ptr, vp, len); next {vp, false} unless s; uuid = s; {np, true}
            elsif klen == 14 && eq_key?(ptr + ks, "begin_snapshot")
              v, np = read_i64(ptr, vp, len); next {vp, false} unless v; bsnap = v; {np, true}
            elsif klen == 12 && eq_key?(ptr + ks, "end_snapshot")
              v, np, ok = read_nullable_i64(ptr, vp, len); next {vp, false} unless ok; esnap = v; {np, true}
            elsif klen == 11 && eq_key?(ptr + ks, "schema_name")
              s, np = read_str(ptr, vp, len); next {vp, false} unless s; name = s; {np, true}
            elsif klen == 4 && eq_key?(ptr + ks, "path")
              s, np = read_str(ptr, vp, len); next {vp, false} unless s; path = s; {np, true}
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
            if klen == 8 && eq_key?(ptr + ks, "table_id")
              v, np = read_i64(ptr, vp, len); next {vp, false} unless v; tid = v; {np, true}
            elsif klen == 10 && eq_key?(ptr + ks, "table_uuid")
              s, np = read_str(ptr, vp, len); next {vp, false} unless s; uuid = s; {np, true}
            elsif klen == 14 && eq_key?(ptr + ks, "begin_snapshot")
              v, np = read_i64(ptr, vp, len); next {vp, false} unless v; bsnap = v; {np, true}
            elsif klen == 12 && eq_key?(ptr + ks, "end_snapshot")
              v, np, ok = read_nullable_i64(ptr, vp, len); next {vp, false} unless ok; esnap = v; {np, true}
            elsif klen == 9 && eq_key?(ptr + ks, "schema_id")
              v, np = read_i64(ptr, vp, len); next {vp, false} unless v; sid = v; {np, true}
            elsif klen == 10 && eq_key?(ptr + ks, "table_name")
              s, np = read_str(ptr, vp, len); next {vp, false} unless s; name = s; {np, true}
            elsif klen == 4 && eq_key?(ptr + ks, "path")
              s, np = read_str(ptr, vp, len); next {vp, false} unless s; path = s; {np, true}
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
            if klen == 9 && eq_key?(ptr + ks, "column_id")
              v, np = read_i64(ptr, vp, len); next {vp, false} unless v; cid = v; {np, true}
            elsif klen == 14 && eq_key?(ptr + ks, "begin_snapshot")
              v, np = read_i64(ptr, vp, len); next {vp, false} unless v; bsnap = v; {np, true}
            elsif klen == 12 && eq_key?(ptr + ks, "end_snapshot")
              v, np, ok = read_nullable_i64(ptr, vp, len); next {vp, false} unless ok; esnap = v; {np, true}
            elsif klen == 8 && eq_key?(ptr + ks, "table_id")
              v, np = read_i64(ptr, vp, len); next {vp, false} unless v; tid = v; {np, true}
            elsif klen == 12 && eq_key?(ptr + ks, "column_order")
              v, np = read_i64(ptr, vp, len); next {vp, false} unless v; corder = v.to_i32; {np, true}
            elsif klen == 11 && eq_key?(ptr + ks, "column_name")
              s, np = read_str(ptr, vp, len); next {vp, false} unless s; cname = s; {np, true}
            elsif klen == 11 && eq_key?(ptr + ks, "column_type")
              s, np = read_str(ptr, vp, len); next {vp, false} unless s; ctype = s; {np, true}
            elsif klen == 8 && eq_key?(ptr + ks, "nullable")
              b, np = read_bool(ptr, vp, len); next {vp, false} if b.nil?; nullable = b; {np, true}
            elsif klen == 15 && eq_key?(ptr + ks, "initial_default")
              s, np, ok = read_nullable_str(ptr, vp, len); next {vp, false} unless ok; init_def = s; {np, true}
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
            if klen == 12 && eq_key?(ptr + ks, "data_file_id")
              v, np = read_i64(ptr, vp, len); next {vp, false} unless v; dfid = v; {np, true}
            elsif klen == 8 && eq_key?(ptr + ks, "table_id")
              v, np = read_i64(ptr, vp, len); next {vp, false} unless v; tid = v; {np, true}
            elsif klen == 14 && eq_key?(ptr + ks, "begin_snapshot")
              v, np = read_i64(ptr, vp, len); next {vp, false} unless v; bsnap = v; {np, true}
            elsif klen == 12 && eq_key?(ptr + ks, "end_snapshot")
              v, np, ok = read_nullable_i64(ptr, vp, len); next {vp, false} unless ok; esnap = v; {np, true}
            elsif klen == 10 && eq_key?(ptr + ks, "file_order")
              v, np = read_i64(ptr, vp, len); next {vp, false} unless v; forder = v; {np, true}
            elsif klen == 4 && eq_key?(ptr + ks, "path")
              s, np = read_str(ptr, vp, len); next {vp, false} unless s; path = s; {np, true}
            elsif klen == 11 && eq_key?(ptr + ks, "file_format")
              s, np = read_str(ptr, vp, len); next {vp, false} unless s; fmt = s; {np, true}
            elsif klen == 12 && eq_key?(ptr + ks, "record_count")
              v, np = read_i64(ptr, vp, len); next {vp, false} unless v; rcnt = v; {np, true}
            elsif klen == 15 && eq_key?(ptr + ks, "file_size_bytes")
              v, np = read_i64(ptr, vp, len); next {vp, false} unless v; fsize = v; {np, true}
            elsif klen == 12 && eq_key?(ptr + ks, "row_id_start")
              v, np = read_i64(ptr, vp, len); next {vp, false} unless v; rstart = v; {np, true}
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
            if klen == 14 && eq_key?(ptr + ks, "delete_file_id")
              v, np = read_i64(ptr, vp, len); next {vp, false} unless v; delid = v; {np, true}
            elsif klen == 8 && eq_key?(ptr + ks, "table_id")
              v, np = read_i64(ptr, vp, len); next {vp, false} unless v; tid = v; {np, true}
            elsif klen == 14 && eq_key?(ptr + ks, "begin_snapshot")
              v, np = read_i64(ptr, vp, len); next {vp, false} unless v; bsnap = v; {np, true}
            elsif klen == 12 && eq_key?(ptr + ks, "end_snapshot")
              v, np, ok = read_nullable_i64(ptr, vp, len); next {vp, false} unless ok; esnap = v; {np, true}
            elsif klen == 12 && eq_key?(ptr + ks, "data_file_id")
              v, np = read_i64(ptr, vp, len); next {vp, false} unless v; dfid = v; {np, true}
            elsif klen == 4 && eq_key?(ptr + ks, "path")
              s, np = read_str(ptr, vp, len); next {vp, false} unless s; path = s; {np, true}
            elsif klen == 12 && eq_key?(ptr + ks, "delete_count")
              v, np = read_i64(ptr, vp, len); next {vp, false} unless v; dcnt = v; {np, true}
            elsif klen == 15 && eq_key?(ptr + ks, "file_size_bytes")
              v, np = read_i64(ptr, vp, len); next {vp, false} unless v; fsize = v; {np, true}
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
            if klen == 12 && eq_key?(ptr + ks, "data_file_id")
              v, np = read_i64(ptr, vp, len); next {vp, false} unless v; dfid = v; {np, true}
            elsif klen == 8 && eq_key?(ptr + ks, "table_id")
              v, np = read_i64(ptr, vp, len); next {vp, false} unless v; tid = v; {np, true}
            elsif klen == 9 && eq_key?(ptr + ks, "column_id")
              v, np = read_i64(ptr, vp, len); next {vp, false} unless v; cid = v; {np, true}
            elsif klen == 11 && eq_key?(ptr + ks, "value_count")
              v, np = read_i64(ptr, vp, len); next {vp, false} unless v; vcnt = v; {np, true}
            elsif klen == 10 && eq_key?(ptr + ks, "null_count")
              v, np = read_i64(ptr, vp, len); next {vp, false} unless v; ncnt = v; {np, true}
            elsif klen == 9 && eq_key?(ptr + ks, "min_value")
              s, np, ok = read_nullable_str(ptr, vp, len); next {vp, false} unless ok; min_v = s; {np, true}
            elsif klen == 9 && eq_key?(ptr + ks, "max_value")
              s, np, ok = read_nullable_str(ptr, vp, len); next {vp, false} unless ok; max_v = s; {np, true}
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
