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
        @store.put(@metadata_path, state.to_json.to_slice)
        @state = state
      end

      def reload : Nil
        @mutex.write do
          @state = load_or_init(@store, @metadata_path)
        end
      end

      private def load_or_init(store : ::ObjectStore, path : String) : MetadataState
        if raw = store.get_if_exists(path)
          MetadataState.from_json(String.new(raw))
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
