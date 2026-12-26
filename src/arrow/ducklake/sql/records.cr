module Arrow
  module DuckLake
    module SQL
      # A committed state of the lake (`ducklake_snapshot` and `ducklake_snapshot_changes`).
      struct SnapshotInfo
        getter snapshot_id : Int64
        getter snapshot_time : Time
        getter schema_version : Int64
        getter next_catalog_id : Int64
        getter next_file_id : Int64
        # What the commit did, such as `inserted_into_table:1`.
        getter changes_made : String?
        getter author : String?
        getter commit_message : String?
        getter commit_extra_info : String?

        def initialize(@snapshot_id, @snapshot_time, @schema_version, @next_catalog_id, @next_file_id,
                       @changes_made = nil, @author = nil, @commit_message = nil, @commit_extra_info = nil)
        end
      end

      # A schema of the lake.
      struct SchemaInfo
        getter schema_id : Int64
        # Names of the schemas that contain this one, and its own name.
        getter names : Array(String)
        getter uuid : String
        # Where the files of its tables are, resolved against the data path.
        getter path : String
        getter begin_snapshot : Int64
        # Schema that contains this one.
        getter parent_schema_id : Int64?

        def initialize(@schema_id, @names, @uuid, @path, @begin_snapshot, @parent_schema_id = nil)
        end

        # Full name, with dots between the names of nested schemas.
        def name : String
          @names.join('.')
        end

        # Full name with every part in double quotes, which also tells the schema `"a.b"` from
        # the schema `b` inside `a`. Methods that take the name of a schema accept it too.
        def quoted_name : String
          @names.join('.') { |part| SQL.quote(part) }
        end
      end

      # A table of the lake. `path` is where its files are, resolved against the data path.
      record TableInfo, table_id : Int64, schema_id : Int64, name : String, uuid : String, path : String, begin_snapshot : Int64

      # A view of the lake, with its SQL text in `dialect`.
      record ViewInfo, view_id : Int64, schema_id : Int64, name : String, uuid : String, dialect : String, sql : String, column_aliases : Array(String), begin_snapshot : Int64

      # A parameter of a macro. `type` and `default_value_type` are DuckLake type names such
      # as `int32`; the usual SQL names, such as `INTEGER`, are translated when a macro is created.
      record MacroParameter, name : String, type : String? = nil, default_value : String? = nil, default_value_type : String? = nil

      # One overload of a macro.
      record MacroImplementation, sql : String, dialect : String = "duckdb", parameters : Array(MacroParameter) = [] of MacroParameter

      # A scalar or table macro of the lake.
      record MacroInfo, macro_id : Int64, schema_id : Int64, name : String, table_macro : Bool, implementations : Array(MacroImplementation)

      # A version of a column, valid from `begin_snapshot` until before `end_snapshot`.
      struct ColumnInfo
        # Identifier of the column, which never changes and is its Parquet field id.
        getter column_id : Int64
        getter begin_snapshot : Int64
        getter end_snapshot : Int64?
        getter name : String
        # DuckLake type, such as `int32` or `decimal(10,2)`.
        getter type : String
        # Value of the column in rows written before it existed.
        getter initial_default : String?
        # Default for new rows, a literal or an SQL expression.
        getter default_value : String?
        getter default_value_type : String
        getter default_value_dialect : String?
        getter? nullable : Bool
        # Column that contains this one, for fields of nested types.
        getter parent_column : Int64?
        # Fields of a struct, the element of a list, or the key and the value of a map.
        getter children : Array(ColumnInfo)

        def initialize(@column_id, @begin_snapshot, @end_snapshot, @name, @type, @initial_default = nil, @default_value = nil,
                       @nullable = true, @parent_column = nil, @default_value_type = "literal", @default_value_dialect = "duckdb",
                       @children = [] of ColumnInfo)
        end

        # Returns `true` if this version is valid at `snapshot_id`.
        def visible_at?(snapshot_id : Int64) : Bool
          SQL.visible?(@begin_snapshot, @end_snapshot, snapshot_id)
        end

        # Returns `true` for structs, lists and maps.
        def nested? : Bool
          ColumnTypes::NESTED.includes?(@type)
        end

        # Returns the Arrow type. Raises `Arrow::UnsupportedError` if there is none.
        #
        # 128-bit integers are `decimal256(39,0)`, times with a zone are in UTC, UUIDs are 16 bytes,
        # and geometry is WKB. The metadata of `#arrow_field` tells them from other columns.
        def arrow_type : Arrow::DataType
          return ColumnTypes.to_arrow(@type, @name) unless nested?
          case @type
          when "struct" then Arrow::DataType.struct_type(@children.map(&.arrow_field))
          when "list"   then Arrow::DataType.list(@children[0].arrow_field)
          else               Arrow::DataType.map(@children[0].arrow_field.with_nullable(false), @children[1].arrow_field)
          end
        end

        # Returns the Arrow field. Raises `Arrow::UnsupportedError` if its type has none.
        def arrow_field : Arrow::Field
          Arrow::Field.new(@name, arrow_type, nullable: @nullable, metadata: ColumnTypes.metadata(@type))
        end

        # Returns `true` if the type of this column, and those of its fields, have Arrow types.
        def supported? : Bool
          nested? ? @children.all?(&.supported?) : !ColumnTypes.to_arrow?(@type).nil?
        end

        # Returns the columns in this one that have no fields or elements, or this one if it has none.
        def leaves : Array(ColumnInfo)
          nested? ? @children.flat_map(&.leaves) : [self]
        end

        # Returns this column and all in it.
        def tree : Array(ColumnInfo)
          [self] + @children.flat_map(&.tree)
        end

        # Returns `true` if `other` is the same column with the same fields, of the same types.
        def same_shape?(other : ColumnInfo) : Bool
          @column_id == other.column_id && @type == other.type && @children.size == other.children.size &&
            @children.zip(other.children).all? { |a, b| a.same_shape?(b) }
        end

        # :nodoc:
        #
        # Returns `true` if this column can have all values of `other`, an earlier version of it.
        def covers?(other : ColumnInfo) : Bool
          @column_id == other.column_id && @type == other.type && other.children.all? { |child| @children.any?(&.covers?(child)) }
        end

        # :nodoc:
        #
        # Returns `true` if a 128-bit integer has the sign and size for this column.
        def fits?(value : Scalar) : Bool
          return true unless value.is_a?(Arrow::Int256)
          case @type
          when "int128"  then Arrow::Int256.new(Int128::MIN) <= value <= Arrow::Int256.new(Int128::MAX)
          when "uint128" then Arrow::Int256.zero <= value <= Arrow::Int256.new(UInt128::MAX)
          else                true
          end
        end

        # Default for new rows if it is a plain value, otherwise `nil`.
        def literal_default : Scalar
          value = @default_value
          return if value.nil? || @default_value_type != "literal" || value.compare("NULL", case_insensitive: true) == 0
          Text.parse(value, self)
        end

        # Default for new rows if it is an SQL expression, otherwise `nil`. Raises
        # `Arrow::UnsupportedError` if only DuckDB can evaluate it.
        def default_expression : Expression?
          value = @default_value
          return if value.nil? || @default_value_type == "literal"
          raise Arrow::UnsupportedError.new("The default of column #{@name.inspect} is an expression in the dialect #{@default_value_dialect.inspect}") unless @default_value_dialect.in?(nil, "", "duckdb")
          Expression.new(value)
        end

        # :nodoc:
        def copy_with(name = @name, type = @type, nullable = @nullable, default_value = @default_value, default_value_type = @default_value_type, children = @children, parent_column = @parent_column) : ColumnInfo
          ColumnInfo.new(@column_id, @begin_snapshot, @end_snapshot, name, type, @initial_default, default_value, nullable, parent_column, default_value_type, @default_value_dialect, children)
        end
      end

      # A data file of a table.
      struct DataFileInfo
        getter data_file_id : Int64
        getter begin_snapshot : Int64
        getter end_snapshot : Int64?
        # Location, resolved against the data path.
        getter path : String
        getter record_count : Int64
        getter file_size_bytes : Int64
        getter footer_size : Int64?
        getter row_id_start : Int64?
        getter partition_id : Int64?
        getter mapping_id : Int64?
        # Newest snapshot with rows in this file, if it has rows of several snapshots.
        getter partial_max : Int64?
        # Key of the file if it is encrypted.
        getter encryption_key : EncryptionKey?

        def initialize(@data_file_id, @begin_snapshot, @end_snapshot, @path, @record_count, @file_size_bytes, @footer_size,
                       @row_id_start, @partition_id, @mapping_id, @partial_max, @encryption_key = nil)
        end

        def encrypted? : Bool
          !@encryption_key.nil?
        end
      end

      # A delete file or deletion vector of a data file.
      struct DeleteFileInfo
        getter delete_file_id : Int64
        getter data_file_id : Int64
        getter begin_snapshot : Int64
        getter end_snapshot : Int64?
        getter path : String
        # `parquet` or `puffin`.
        getter format : String
        getter delete_count : Int64
        getter file_size_bytes : Int64
        getter partial_max : Int64?
        # Key of the file if it is encrypted.
        getter encryption_key : EncryptionKey?

        def initialize(@delete_file_id, @data_file_id, @begin_snapshot, @end_snapshot, @path, @format, @delete_count,
                       @file_size_bytes, @partial_max, @encryption_key = nil)
        end

        def encrypted? : Bool
          !@encryption_key.nil?
        end
      end

      # Statistics of one column in one file.
      record FileStats, column_id : Int64, value_count : Int64?, null_count : Int64?, min : String?, max : String?, contains_nan : Bool?, column_size : Int64 = 0_i64, extra : String? = nil do
        # :nodoc:
        def copy_with_size(sizes : Hash(Int64, Int64)) : FileStats
          copy_with(column_size: sizes[column_id]? || 0_i64)
        end
      end

      # A key of a partitioned table: a column and a transform such as `identity` or `bucket(16)`.
      record PartitionField, column_id : Int64, transform : String

      # How the rows of a table are divided over files.
      record PartitionSpec, partition_id : Int64, fields : Array(PartitionField)

      # A key by which files of a table are sorted. `expression` is SQL in `dialect`.
      record SortKey, expression : String, descending : Bool = false, nulls_first : Bool = false, dialect : String = "duckdb"

      # :nodoc:
      def self.visible?(begin_snapshot : Int64, end_snapshot : Int64?, snapshot_id : Int64) : Bool
        begin_snapshot <= snapshot_id && (end_snapshot.nil? || snapshot_id < end_snapshot)
      end
    end
  end
end
