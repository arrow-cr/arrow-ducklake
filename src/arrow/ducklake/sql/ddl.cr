module Arrow
  module DuckLake
    module SQL
      # Changes of schemas, tables, views and macros.
      #
      # On a `Catalog` each method commits one snapshot and returns its identifier, unless it says
      # otherwise. On a `Transaction` they belong to its commit, together with changes of rows.
      module Definitions
        # Runs a change, and returns the identifier of the snapshot.
        private abstract def define(&step : Definer -> Nil) : Int64

        # Drops a schema. With `cascade` everything in it is dropped too, otherwise it must be empty.
        def drop_schema(name : String, cascade : Bool = false) : Int64
          define(&.drop_schema(name, cascade))
        end

        # Drops a table. Its files stay until no snapshot has them, see `Catalog#expire_snapshots`.
        def drop_table(schema_name : String, table_name : String) : Int64
          define(&.drop_table(schema_name, table_name))
        end

        # Renames a table.
        def rename_table(schema_name : String, table_name : String, new_name : String) : Int64
          raise ArgumentError.new("A table needs a name") if new_name.empty?
          define(&.rename_table(schema_name, table_name, new_name))
        end

        # Adds a column. Rows written before have `default`, which is also the default for new rows.
        def add_column(schema_name : String, table_name : String, name : String, type : Arrow::DataType, nullable : Bool = true, default = nil) : Int64
          add_column(schema_name, table_name, Arrow::Field.new(name, type, nullable), default)
        end

        # :ditto:
        #
        # The metadata of `field` can tell more about the type, see `ColumnTypes`.
        def add_column(schema_name : String, table_name : String, field : Arrow::Field, default = nil) : Int64
          column = Definer.column(field, default)
          define(&.add_column(schema_name, table_name, column))
        end

        # Adds a field to the struct `parent`: the name of a column, or a path such as
        # `order.customer`, `tags.element` for the elements of a list, or `limits.value` for the
        # values of a map. Old values of the struct have `default` in it.
        #
        # ```
        # lake.add_field("main", "orders", "customer.address", Arrow::Field.new("zip", Arrow::DataType.utf8_view))
        # ```
        def add_field(schema_name : String, table_name : String, parent : String, field : Arrow::Field, default = nil) : Int64
          column = Definer.column(field.with_nullable(true), default)
          define(&.add_field(schema_name, table_name, parent, column))
        end

        # Drops a column, or the field of a struct that a path such as `customer.address` leads to.
        # Older snapshots keep it.
        def drop_column(schema_name : String, table_name : String, name : String) : Int64
          define(&.drop_column(schema_name, table_name, name))
        end

        # Renames a column, or the field of a struct that a path such as `customer.address` leads
        # to. Files need no change, since they identify columns by number.
        def rename_column(schema_name : String, table_name : String, name : String, new_name : String) : Int64
          raise ArgumentError.new("A column needs a name") if new_name.empty?
          define(&.rename_column(schema_name, table_name, name, new_name))
        end

        # Changes the type of a column to one that can hold all of its values, such as int32 to
        # int64. `name` can be the path of a field.
        #
        # A struct gets the fields of the new type: those it lacks are added, and those that `type`
        # lacks are dropped.
        def change_column_type(schema_name : String, table_name : String, name : String, type : Arrow::DataType) : Int64
          change_column_type(schema_name, table_name, name, Arrow::Field.new("", type))
        end

        # :ditto:
        #
        # The metadata of `type` can tell more about the type, see `ColumnTypes`; its name does not matter.
        def change_column_type(schema_name : String, table_name : String, name : String, type : Arrow::Field) : Int64
          target = Definer.column(type.with_name("type"))
          define(&.change_column_type(schema_name, table_name, name, target))
        end

        # Sets the default for new rows. Existing rows do not change.
        def set_column_default(schema_name : String, table_name : String, name : String, value) : Int64
          define(&.set_column_default(schema_name, table_name, name) { |column| {Definer.default_text(value, column), "literal"} })
        end

        # Sets the default for new rows to an SQL expression. See `Expression` for those that
        # are evaluated here; with any other, batches appended here must have the column.
        def set_column_default_expression(schema_name : String, table_name : String, name : String, expression : String) : Int64
          define(&.set_column_default(schema_name, table_name, name) { {expression, "expression"} })
        end

        # Allows null values in a column.
        def drop_not_null(schema_name : String, table_name : String, name : String) : Int64
          define(&.set_nullable(schema_name, table_name, name, true))
        end

        # Divides new files of a table by the values of `keys`: names of columns, or transforms
        # such as `"year(created)"` and `"bucket(16, id)"`. Without keys, partitioning ends.
        def set_partitioning(schema_name : String, table_name : String, keys : Array(String)) : Int64
          define(&.set_partitioning(schema_name, table_name, keys))
        end

        # Orders the rows of new files of a table by `keys`. Without keys, ordering ends.
        def set_sort_keys(schema_name : String, table_name : String, keys : Array(String | SortKey) | Array(String) | Array(SortKey)) : Int64
          define(&.set_sort_keys(schema_name, table_name, keys))
        end

        # Sets a tag of a table, or of one of its columns, or removes it if `value` is `nil`.
        # DuckDB shows the tag `comment` as a comment.
        def set_table_tag(schema_name : String, table_name : String, key : String, value : String?, column : String? = nil) : Int64
          define(&.set_table_tag(schema_name, table_name, key, value, column))
        end

        # Sets a tag of a view, or of one of its columns, or removes it if `value` is `nil`.
        def set_view_tag(schema_name : String, view_name : String, key : String, value : String?, column : String? = nil) : Int64
          define(&.set_view_tag(schema_name, view_name, key, value, column))
        end

        # Creates a view with the query `sql`, which is stored but not checked or run: views are
        # for DuckDB and other SQL engines, see `ViewInfo#sql`.
        def create_view(schema_name : String, name : String, sql : String, column_aliases : Array(String) = [] of String, dialect : String = "duckdb", or_replace : Bool = false) : Int64
          raise ArgumentError.new("A view needs a name") if name.empty?
          uuid = UUID.v7.to_s
          define(&.create_view(schema_name, name, sql, column_aliases, dialect, or_replace, uuid))
        end

        # Drops a view.
        def drop_view(schema_name : String, name : String) : Int64
          define(&.drop_view(schema_name, name))
        end

        # Renames a view.
        def rename_view(schema_name : String, name : String, new_name : String) : Int64
          raise ArgumentError.new("A view needs a name") if new_name.empty?
          define(&.rename_view(schema_name, name, new_name))
        end

        # Creates a macro, which only DuckDB evaluates. With `table` its SQL is a query,
        # otherwise an expression. Several implementations differ in their number of parameters.
        #
        # ```
        # add = Arrow::DuckLake::SQL::MacroImplementation.new("a + b", parameters: [
        #   Arrow::DuckLake::SQL::MacroParameter.new("a"), Arrow::DuckLake::SQL::MacroParameter.new("b", default_value: "1", default_value_type: "int32"),
        # ])
        # lake.create_macro("main", "add", [add])
        # ```
        def create_macro(schema_name : String, name : String, implementations : Array(MacroImplementation), table : Bool = false, or_replace : Bool = false) : Int64
          raise ArgumentError.new("A macro needs a name") if name.empty?
          raise ArgumentError.new("A macro needs an implementation") if implementations.empty?
          define(&.create_macro(schema_name, name, implementations, table, or_replace))
        end

        # Drops a macro.
        def drop_macro(schema_name : String, name : String) : Int64
          define(&.drop_macro(schema_name, name))
        end
      end

      class Catalog
        include Definitions

        private def define(&step : Definer -> Nil) : Int64
          commit { |c| step.call(Definer.new(c)) }
        end

        # Creates a schema, inside the schema `parent` if given.
        def create_schema(name : String, parent : String? = nil, if_not_exists : Bool = false) : SchemaInfo
          raise ArgumentError.new("A schema needs a name") if name.empty?
          uuid = UUID.v7.to_s
          # Reading it later could fail, or find what others made of it.
          found : SchemaInfo? = nil
          commit do |c|
            Definer.new(c).create_schema(name, parent, if_not_exists, uuid)
            above = parent ? find_schema(c.conn, parent, c.snapshot_id).schema_id : nil
            created = find_schemas(c.conn, c.snapshot_id).select { |schema| schema.parent_schema_id == above && SQL.same_name?(schema.names.last, name) }
            found = created.find { |schema| schema.names.last == name } || created.first?
          end
          found || raise NotFoundError.new("DuckLake schema #{name.inspect} was dropped")
        end

        # Creates a table with the columns of `schema` and returns a handle to it.
        #
        # - `partition_by`: names of columns, or transforms such as `"year(created)"` or `"bucket(16, id)"`.
        # - `sort_by`: names of columns or `SortKey`s that order the rows of each file.
        # - `defaults`: values for columns that later batches leave out.
        #
        # ```
        # lake.create_table("main", "events", schema, partition_by: ["month(created)"], sort_by: ["user_id"])
        # ```
        def create_table(
          schema_name : String,
          table_name : String,
          schema : Arrow::Schema,
          partition_by : Array(String) = [] of String,
          sort_by : Array(String | SortKey) | Array(String) | Array(SortKey) = [] of String,
          defaults : Hash(String, _) = {} of String => Scalar,
          comment : String? = nil,
          if_not_exists : Bool = false,
        ) : Table
          columns = Definer.columns(table_name, schema, defaults)
          uuid = UUID.v7.to_s
          created : Table? = nil
          commit do |c|
            Definer.new(c).create_table(schema_name, table_name, columns, partition_by, sort_by, comment, if_not_exists, uuid)
            created = table(c.conn, schema_name, table_name, c.snapshot_id)
          end
          created.not_nil!
        end

        # Forbids null values in a column. Raises `Arrow::SchemaError` if it has some.
        def set_not_null(schema_name : String, table_name : String, name : String, pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : Int64
          retry_conflicts do
            base = current_snapshot
            handle = table(schema_name, table_name)
            column = handle.state(base.snapshot_id).column(name)
            handle.check_no_nulls(column.name, base.snapshot_id, pool)
            commit(base, [Claims.new.constrain(handle.table_id)]) { |c| Definer.new(c).set_nullable(handle.table_id, column.name, false) }
          end
        end

        # Returns the tags of a table, or of one of its columns, at `snapshot_id` or now.
        def table_tags(schema_name : String, table_name : String, column : String? = nil, snapshot_id : Int64? = nil) : Hash(String, String)
          @backend.read do |conn|
            at = snapshot(conn, snapshot_id)
            info = find_table(conn, find_schema(conn, schema_name, at.snapshot_id), table_name, at.snapshot_id)
            next read_tags(conn, "ducklake_tag", {"object_id" => info.table_id.as(Value)}, at.snapshot_id) unless column
            state = TableState.load(conn, @storage, at, info.table_id).not_nil!
            read_tags(conn, "ducklake_column_tag", {"table_id" => info.table_id.as(Value), "column_id" => state.column(column).column_id.as(Value)}, at.snapshot_id)
          end
        end

        # Returns the tags of a view, or of one of its columns, at `snapshot_id` or now.
        def view_tags(schema_name : String, view_name : String, column : String? = nil, snapshot_id : Int64? = nil) : Hash(String, String)
          @backend.read do |conn|
            id = snapshot(conn, snapshot_id).snapshot_id
            view = SQL.named(find_views(conn, find_schema(conn, schema_name, id), id), view_name) || raise NotFoundError.new("DuckLake view #{schema_name}.#{view_name} not found")
            next read_tags(conn, "ducklake_tag", {"object_id" => view.view_id.as(Value)}, id) unless column
            next {} of String => String unless conn.table_exists?("ducklake_view_column_tag")
            read_tags(conn, "ducklake_view_column_tag", {"view_id" => view.view_id.as(Value), "column_name" => column.as(Value)}, id)
          end
        end

        # :nodoc:
        #
        # Runs the block again while it raises `ConflictError`, up to `max_retries` times. What already
        # waited for `busy_timeout` does not wait again.
        def retry_conflicts(& : -> T) : T forall T
          attempt = 0
          loop do
            return yield
          rescue ex : AlreadyExistsError | BusyError
            raise ex
          rescue ex : ConflictError
            raise ex if attempt >= @max_retries
            SQL.backoff(attempt)
            attempt += 1
          end
        end

        private def read_tags(conn : Connection, table : String, object : Hash(String, Value), snapshot_id : Int64) : Hash(String, String)
          condition = object.keys.join(" AND ") { |column| "#{column} = ?" }
          args = object.values + [snapshot_id, snapshot_id] of Value
          tags = {} of String => String
          conn.query("SELECT \"key\", \"value\" FROM #{table} WHERE #{condition} AND begin_snapshot <= ? AND (end_snapshot IS NULL OR end_snapshot > ?)", args).each do |row|
            SQL.str?(row[1]).try { |value| tags[SQL.str(row[0])] = value }
          end
          tags
        end
      end

      # :nodoc:
      def self.same_name?(a : String, b : String) : Bool
        a.compare(b, case_insensitive: true) == 0
      end

      # :nodoc:
      #
      # Changes definitions in a commit. Later changes see the earlier ones.
      class Definer
        # Longest name that is also used as the name of a directory.
        private MAX_DIRECTORY_NAME = 128
        # Types that catalogs of version 1.0 do not have.
        private ADDED_TYPES = {"null", "timestamptz_ns"}

        @conn : Connection
        @catalog : Catalog
        @id : Int64

        def initialize(@c : Commit)
          @conn = @c.conn
          @catalog = @c.catalog
          @id = @c.snapshot_id
        end

        # Describes a column like `field` with the default `default`. The identifiers of it and its
        # fields count from 0, and are only those of a table once it is `numbered`.
        def self.column(field : Arrow::Field, default = nil) : ColumnInfo
          raise ArgumentError.new("A column needs a name") if field.name.empty?
          column = part(field, 0)
          text = default_text(default, column)
          ColumnInfo.new(0_i64, 0_i64, nil, field.name, column.type, text, text, field.nullable?, children: column.children)
        end

        private def self.part(field : Arrow::Field, depth : Int32) : ColumnInfo
          raise Arrow::UnsupportedError.new("DuckLake columns with more than 60 levels are not supported") if depth > 60
          type = field.data_type
          while type.dictionary?
            type = type.dict_value_type
          end
          name = ColumnTypes.from_arrow(field)
          fields = case name
                   when "struct" then type.child_fields.not_nil!
                   when "list"   then [Arrow::Field.new("element", type.list_element_type, metadata: type.child_field(0).metadata)]
                   when "map"
                     [Arrow::Field.new("key", type.map_key_type, metadata: type.child_field(0).metadata), Arrow::Field.new("value", type.map_value_type, metadata: type.child_field(1).metadata)]
                   else [] of Arrow::Field
                   end
          check_names(fields)
          ColumnInfo.new(0_i64, 0_i64, nil, field.name, name, children: fields.map { |child| part(child, depth + 1) })
        end

        private def self.check_names(fields : Array(Arrow::Field)) : Nil
          names = Set(String).new
          fields.each do |field|
            raise ArgumentError.new("A column needs a name") if field.name.empty?
            raise Arrow::SchemaError.new("The schema has several columns named #{field.name.inspect}, ignoring case") unless names.add?(field.name.downcase)
          end
        end

        # Describes the columns of a new table.
        def self.columns(table_name : String, schema : Arrow::Schema, defaults : Hash(String, _)) : Array(ColumnInfo)
          raise ArgumentError.new("A table needs a name") if table_name.empty?
          raise ArgumentError.new("A DuckLake table needs at least one column") if schema.fields.empty?
          defaults.each_key { |name| raise ArgumentError.new("The schema has no column #{name.inspect}") unless schema.index_of?(name) }
          check_names(schema.fields)
          id = 1_i64
          schema.fields.map do |field|
            column = defaults.has_key?(field.name) ? column(field, defaults[field.name]) : column(field)
            column = numbered(column, id, 0_i64)
            id += column.tree.size
            column
          end
        end

        # Returns `column` with identifiers from `id` on for it and its fields, in order.
        def self.numbered(column : ColumnInfo, id : Int64, snapshot_id : Int64, parent : Int64? = nil) : ColumnInfo
          following = id + 1
          children = column.children.map do |child|
            numbered(child, following, snapshot_id, id).tap { |result| following += result.tree.size }
          end
          ColumnInfo.new(id, snapshot_id, nil, column.name, column.type, column.initial_default, column.default_value, column.nullable?, parent,
            column.default_value_type, column.default_value_dialect, children)
        end

        # Returns the catalog form of a default, or `nil` for none.
        def self.default_text(value, column : ColumnInfo) : String?
          Defaults.format(Defaults.value(value, column), column)
        end

        def create_schema(name : String, parent : String?, if_not_exists : Bool, uuid : String) : Nil
          container = parent.try { |text| schema(text) }
          raise Arrow::UnsupportedError.new("DuckLake 1.0 catalogs have no nested schemas; open this one with migrate: true") if container && @catalog.version == "1.0"
          if @catalog.find_schemas(@conn, @id).any? { |schema| schema.parent_schema_id == container.try(&.schema_id) && SQL.same_name?(schema.names.last, name) }
            return if if_not_exists
            raise AlreadyExistsError.new("DuckLake schema #{name.inspect} already exists")
          end
          id = @c.catalog_id
          @c.insert("ducklake_schema", {
            "schema_id" => id, "schema_uuid" => uuid, "begin_snapshot" => @id, "schema_name" => name,
            "path" => container ? "#{uuid}/" : directory_name(name, uuid), "path_is_relative" => true, "parent_schema_id" => container.try(&.schema_id),
          })
          @c.created("created_schema", id, (container.try(&.names) || [] of String) + [name])
          @c.schema_changed
        end

        def drop_schema(name : String, cascade : Bool) : Nil
          dropped = [schema(name)]
          # parents come before the schemas in them
          @catalog.find_schemas(@conn, @id).each { |schema| dropped << schema if dropped.any? { |parent| parent.schema_id == schema.parent_schema_id } }
          tables = dropped.flat_map { |schema| @catalog.find_tables(@conn, schema, @id) }
          views = dropped.flat_map { |schema| @catalog.find_views(@conn, schema, @id) }
          macros = dropped.flat_map { |schema| @catalog.find_macros(@conn, schema, @id) }
          unless cascade || (dropped.size == 1 && tables.empty? && views.empty? && macros.empty?)
            content = dropped[1..].map(&.name) + tables.map(&.name) + views.map(&.name) + macros.map(&.name)
            raise ConflictError.new("DuckLake schema #{name.inspect} is not empty: it has #{content.first(5).join(", ")}. Use cascade: true to drop them too")
          end
          tables.each { |table| drop(table) }
          views.each { |view| drop(view) }
          macros.each { |entry| drop(entry) }
          dropped.each do |schema|
            @c.seen(schema.schema_id)
            @c.finish("ducklake_schema", "schema_id", schema.schema_id)
            @c.dropped("dropped_schema", schema.schema_id)
          end
          @c.schema_changed
        end

        def create_table(schema_name : String, table_name : String, columns : Array(ColumnInfo), partition_by : Array(String), sort_by : Enumerable, comment : String?, if_not_exists : Bool, uuid : String) : Nil
          container = schema(schema_name)
          columns.each { |column| check_version(column) }
          if entry_exists?(container, table_name)
            return if if_not_exists && SQL.named(@catalog.find_tables(@conn, container, @id), table_name)
            raise AlreadyExistsError.new("DuckLake table #{schema_name}.#{table_name} already exists")
          end
          id = @c.catalog_id
          @c.insert("ducklake_table", {
            "table_id" => id, "table_uuid" => uuid, "begin_snapshot" => @id, "schema_id" => container.schema_id,
            "table_name" => table_name, "path" => directory_name(table_name, uuid), "path_is_relative" => true,
          })
          columns.each { |column| insert_columns(id, column) }
          @c.created("created_table", id, container.names + [table_name])
          @c.schema_changed(id)
          insert_partition(id, partition_fields(columns, partition_by)) unless partition_by.empty?
          insert_sort_keys(id, checked_sort_keys(columns, sort_by)) unless sort_by.empty?
          insert_tag("ducklake_tag", {"object_id" => id.as(Value)}, "comment", comment) if comment
        end

        def drop_table(schema_name : String, table_name : String) : Nil
          drop(locate(schema_name, table_name).info)
          @c.schema_changed
        end

        def rename_table(schema_name : String, table_name : String, new_name : String) : Nil
          container = schema(schema_name)
          info = @catalog.find_table(@conn, container, table_name, @id)
          @c.seen(info.table_id)
          return if info.name == new_name
          raise AlreadyExistsError.new("DuckLake table #{schema_name}.#{new_name} already exists") if entry_exists?(container, new_name, info.table_id)
          path = @conn.query_one?("SELECT path, path_is_relative FROM ducklake_table WHERE table_id = ? AND end_snapshot IS NULL", [info.table_id] of Value).not_nil!
          @c.finish("ducklake_table", "table_id", info.table_id)
          @c.insert("ducklake_table", {
            "table_id" => info.table_id, "table_uuid" => info.uuid, "begin_snapshot" => @id, "schema_id" => container.schema_id,
            "table_name" => new_name, "path" => SQL.str?(path[0]), "path_is_relative" => SQL.bool(path[1], true),
          })
          @c.created("created_table", info.table_id, container.names + [new_name])
          @c.schema_changed(info.table_id)
        end

        def add_column(schema_name : String, table_name : String, column : ColumnInfo) : Nil
          alter(schema_name, table_name) do |state|
            name = column.name
            raise AlreadyExistsError.new("DuckLake table #{table_name} already has a column #{name.inspect}") if state.columns.any? { |other| SQL.same_name?(other.name, name) }
            if !column.nullable? && column.initial_default.nil? && @c.rows?(state.info.table_id)
              raise ArgumentError.new("Column #{name.inspect} needs a default, since the rows of the table cannot be null in it")
            end
            add(state, column, nil, @c.rows(state.info.table_id))
          end
        end

        def add_field(schema_name : String, table_name : String, parent : String, column : ColumnInfo) : Nil
          alter(schema_name, table_name) do |state|
            struct_column = state.find(parent)
            raise Arrow::SchemaError.new("Column #{parent.inspect} is of type #{struct_column.type}; only structs have fields") unless struct_column.type == "struct"
            raise AlreadyExistsError.new("Column #{parent.inspect} already has a field #{column.name.inspect}") if struct_column.children.any? { |other| SQL.same_name?(other.name, column.name) }
            add(state, column, struct_column.column_id, @c.rows(state.info.table_id))
          end
        end

        private def add(state : TableState, column : ColumnInfo, parent : Int64?, rows : Int64) : Nil
          check_version(column)
          table_id = state.info.table_id
          last = @conn.query_one?("SELECT MAX(column_id), MAX(column_order) FROM ducklake_column WHERE table_id = ?", [table_id] of Value).not_nil!
          column = Definer.numbered(column, Math.max(SQL.int(last[0]), SQL.int(last[1])) + 1, @id, parent)
          insert_columns(table_id, column)
          return unless rows > 0
          Stats.constant(column, parent.nil?).each do |entry|
            next if entry.min.nil? && entry.value_count != 0
            nulls = entry.null_count.try(&.> 0)
            exact = entry.min ? true : nil
            @c.insert("ducklake_table_column_stats", {
              "table_id" => table_id, "column_id" => entry.column_id, "contains_null" => nulls, "contains_nan" => entry.contains_nan,
              "min_value" => entry.min, "max_value" => entry.max, "min_is_exact" => exact, "max_is_exact" => exact,
            })
          end
        end

        def drop_column(schema_name : String, table_name : String, name : String) : Nil
          alter(schema_name, table_name) do |state|
            column = state.find(name)
            if parent = column.parent_column
              siblings = state.column_with_id?(parent).not_nil!
              raise Arrow::SchemaError.new("Cannot drop #{name.inspect}: it is not a field of a struct") unless siblings.type == "struct"
              raise DuckLakeError.new("Cannot drop the only field of the struct #{siblings.name.inspect}") if siblings.children.size == 1
            else
              raise DuckLakeError.new("Cannot drop the only column of DuckLake table #{table_name}") if state.columns.size == 1
              if state.partition.try(&.fields.any?(&.column_id.== column.column_id))
                raise DuckLakeError.new("Cannot drop column #{name.inspect}: the table is partitioned by it")
              end
              if state.sort_keys.any? { |key| mentions?(key.expression, column.name) }
                raise DuckLakeError.new("Cannot drop column #{name.inspect}: the table is sorted by it")
              end
            end
            remove(state, column)
          end
        end

        private def remove(state : TableState, column : ColumnInfo) : Nil
          table_id = state.info.table_id
          column.tree.each do |part|
            args = [@id, table_id, part.column_id] of Value
            @conn.exec("UPDATE ducklake_column SET end_snapshot = ? WHERE table_id = ? AND column_id = ? AND end_snapshot IS NULL", args)
            @conn.exec("UPDATE ducklake_column_tag SET end_snapshot = ? WHERE table_id = ? AND column_id = ? AND end_snapshot IS NULL", args)
            @conn.exec("DELETE FROM ducklake_table_column_stats WHERE table_id = ? AND column_id = ?", [table_id, part.column_id] of Value)
          end
        end

        def rename_column(schema_name : String, table_name : String, name : String, new_name : String) : Nil
          alter(schema_name, table_name) do |state|
            column = state.find(name)
            siblings = state.columns
            if parent = column.parent_column
              container = state.column_with_id?(parent).not_nil!
              raise Arrow::SchemaError.new("Cannot rename #{name.inspect}: it is not a field of a struct") unless container.type == "struct"
              siblings = container.children
            end
            if siblings.any? { |other| other.column_id != column.column_id && SQL.same_name?(other.name, new_name) }
              raise AlreadyExistsError.new("DuckLake table #{table_name} already has a column #{new_name.inspect}")
            end
            replace_column(state, column.copy_with(name: new_name))
            next if column.parent_column || state.sort_keys.none? { |key| mentions?(key.expression, column.name) }
            keys = state.sort_keys.map { |key| simple_key?(key, column.name) ? key.copy_with(expression: identifier(new_name)) : key }
            raise DuckLakeError.new("Cannot rename column #{name.inspect}: the table is sorted by an expression of it") if keys.any? { |key| mentions?(key.expression, column.name) }
            replace_sort_keys(state.info.table_id, keys)
          end
        end

        def change_column_type(schema_name : String, table_name : String, name : String, target : ColumnInfo) : Nil
          alter(schema_name, table_name) do |state|
            column = state.find(name)
            check_type(name, column, target)
            next :unchanged unless evolve(state, column, target)
            spec = state.partition
            keys = spec.try(&.fields.select(&.column_id.== column.column_id))
            next if spec.nil? || keys.nil? || keys.empty?
            changed = column.copy_with(type: target.type)
            keys.each { |field| Transform.validate!(field.transform, changed) }
            # Values of the new type are in other buckets.
            insert_partition(state.info.table_id, spec.fields) if keys.any?(&.transform.starts_with?("bucket"))
          end
        end

        private def check_type(name : String, column : ColumnInfo, target : ColumnInfo) : Nil
          unless column.nested? || target.nested? ? column.type == target.type : ColumnTypes.promotable?(column.type, target.type)
            raise Arrow::SchemaError.new("Cannot change column #{name.inspect} from #{column.type} to #{target.type}: only types that hold every old value are possible")
          end
          check_version(target)
          matching(column, target) { |old, new| check_type("#{name}.#{old.name}", old, new) if old }
          return unless column.type == "struct" && column.children.none? { |child| target.children.any? { |other| SQL.same_name?(other.name, child.name) } }
          raise Arrow::SchemaError.new("Cannot change column #{name.inspect}: the new struct has none of its fields")
        end

        # Yields each part of `target` with the part of `column` that it replaces.
        private def matching(column : ColumnInfo, target : ColumnInfo, & : ColumnInfo?, ColumnInfo ->) : Nil
          target.children.each_with_index do |new, i|
            old = target.type == "struct" ? column.children.find { |child| SQL.same_name?(child.name, new.name) } : column.children[i]
            yield old, new
          end
        end

        # Gives a column and its fields the types of `target`. Returns `false` if nothing changes.
        private def evolve(state : TableState, column : ColumnInfo, target : ColumnInfo) : Bool
          unless column.nested?
            return false if column.type == target.type
            changed = column.copy_with(type: target.type)
            replace_column(state, changed)
            retype_stats(state.info.table_id, column, changed)
            return true
          end
          changed = false
          matching(column, target) do |old, new|
            if old
              changed = true if evolve(state, old, new)
            else
              add(state, new.copy_with(nullable: true), column.column_id, @c.rows(state.info.table_id))
              changed = true
            end
          end
          return changed unless column.type == "struct"
          column.children.each do |child|
            next if target.children.any? { |other| SQL.same_name?(other.name, child.name) }
            remove(state, child)
            changed = true
          end
          changed
        end

        # The block returns the default and its type.
        def set_column_default(schema_name : String, table_name : String, name : String, & : ColumnInfo -> {String?, String}) : Nil
          alter(schema_name, table_name) do |state|
            column = state.column(name)
            value, type = yield column
            replace_column(state, column.copy_with(default_value: value, default_value_type: type))
          end
        end

        def set_nullable(schema_name : String, table_name : String, name : String, nullable : Bool) : Nil
          set_nullable(locate(schema_name, table_name).info.table_id, name, nullable)
        end

        def set_nullable(table_id : Int64, name : String, nullable : Bool) : Nil
          @c.seen(table_id)
          state = @c.load(table_id)
          column = state.column(name)
          return if column.nullable? == nullable
          replace_column(state, column.copy_with(nullable: nullable))
          @c.altered(table_id)
          @c.schema_changed(table_id)
        end

        def set_partitioning(schema_name : String, table_name : String, keys : Array(String)) : Nil
          alter(schema_name, table_name) do |state|
            fields = partition_fields(state.columns, keys)
            skipped = @catalog.settings(@conn, state.info).skip_stats_columns
            raise DuckLakeError.new("Cannot partition by a column in the option skip_stats_columns") if fields.any? { |field| skipped.includes?(field.column_id) }
            if fields.empty?
              @c.finish("ducklake_partition_info", "table_id", state.info.table_id)
            else
              insert_partition(state.info.table_id, fields)
            end
          end
        end

        def set_sort_keys(schema_name : String, table_name : String, keys : Enumerable) : Nil
          alter(schema_name, table_name, versioned: false) do |state|
            replace_sort_keys(state.info.table_id, checked_sort_keys(state.columns, keys))
          end
        end

        def set_table_tag(schema_name : String, table_name : String, key : String, value : String?, column : String?) : Nil
          alter(schema_name, table_name, versioned: false) do |state|
            table_id = state.info.table_id
            if column
              insert_tag("ducklake_column_tag", {"table_id" => table_id.as(Value), "column_id" => state.column(column).column_id.as(Value)}, key, value)
            else
              insert_tag("ducklake_tag", {"object_id" => table_id.as(Value)}, key, value)
            end
          end
        end

        def set_view_tag(schema_name : String, view_name : String, key : String, value : String?, column : String?) : Nil
          view = locate_view(schema_name, view_name)
          if column
            raise Arrow::UnsupportedError.new("DuckLake 1.0 catalogs have no tags for view columns") unless @conn.table_exists?("ducklake_view_column_tag")
            insert_tag("ducklake_view_column_tag", {"view_id" => view.view_id.as(Value), "column_name" => column.as(Value)}, key, value)
          else
            insert_tag("ducklake_tag", {"object_id" => view.view_id.as(Value)}, key, value)
          end
          @c.changes.add("altered_view", view.view_id) unless @c.new?(view.view_id)
          @c.schema_changed
        end

        def create_view(schema_name : String, name : String, sql : String, column_aliases : Array(String), dialect : String, or_replace : Bool, uuid : String) : Nil
          container = schema(schema_name)
          existing = SQL.named(@catalog.find_views(@conn, container, @id), name)
          if existing && or_replace
            drop(existing)
          elsif entry_exists?(container, name)
            raise AlreadyExistsError.new("DuckLake table or view #{schema_name}.#{name} already exists")
          end
          insert_view(container, @c.catalog_id, uuid, name, sql, dialect, column_aliases)
        end

        def drop_view(schema_name : String, name : String) : Nil
          drop(locate_view(schema_name, name))
          @c.schema_changed
        end

        def rename_view(schema_name : String, name : String, new_name : String) : Nil
          view = locate_view(schema_name, name)
          return if view.name == new_name
          container = schema(schema_name)
          raise AlreadyExistsError.new("DuckLake table or view #{schema_name}.#{new_name} already exists") if entry_exists?(container, new_name, view.view_id)
          @c.finish("ducklake_view", "view_id", view.view_id)
          insert_view(container, view.view_id, view.uuid, new_name, view.sql, view.dialect, view.column_aliases)
        end

        def create_macro(schema_name : String, name : String, implementations : Array(MacroImplementation), table : Bool, or_replace : Bool) : Nil
          container = schema(schema_name)
          existing = SQL.named(@catalog.find_macros(@conn, container, @id), name)
          if existing
            raise AlreadyExistsError.new("DuckLake macro #{schema_name}.#{name} already exists") unless or_replace
            drop(existing)
          end
          id = @c.catalog_id
          @c.insert("ducklake_macro", {"schema_id" => container.schema_id, "macro_id" => id, "macro_name" => name, "begin_snapshot" => @id})
          implementations.each_with_index do |implementation, i|
            @c.insert("ducklake_macro_impl", {"macro_id" => id, "impl_id" => i.to_i64, "dialect" => implementation.dialect, "sql" => implementation.sql, "type" => table ? "table" : "scalar"})
            implementation.parameters.each_with_index do |parameter, p|
              @c.insert("ducklake_macro_parameters", {
                "macro_id" => id, "impl_id" => i.to_i64, "column_id" => p.to_i64, "parameter_name" => parameter.name, "parameter_type" => MacroTypes.normalize(parameter.type),
                "default_value" => parameter.default_value || "NULL", "default_value_type" => MacroTypes.normalize(parameter.default_value_type),
              })
            end
          end
          @c.created(table ? "created_table_macro" : "created_scalar_macro", id, container.names + [name])
          @c.schema_changed
        end

        def drop_macro(schema_name : String, name : String) : Nil
          container = schema(schema_name)
          drop(SQL.named(@catalog.find_macros(@conn, container, @id), name) || raise NotFoundError.new("DuckLake macro #{schema_name}.#{name} not found"))
          @c.schema_changed
        end

        private def schema(name : String) : SchemaInfo
          @catalog.find_schema(@conn, name, @id).tap { |schema| @c.seen(schema.schema_id) }
        end

        # Changes the definition of a table, unless the block returns `:unchanged`.
        private def alter(schema_name : String, table_name : String, versioned : Bool = true, & : TableState -> _) : Nil
          state = locate(schema_name, table_name)
          return if (yield state) == :unchanged
          @c.altered(state.info.table_id)
          versioned ? @c.schema_changed(state.info.table_id) : @c.schema_changed
        end

        private def locate(schema_name : String, table_name : String) : TableState
          id = @catalog.find_table(@conn, schema(schema_name), table_name, @id).table_id
          @c.seen(id)
          @c.load(id)
        end

        private def locate_view(schema_name : String, name : String) : ViewInfo
          view = SQL.named(@catalog.find_views(@conn, schema(schema_name), @id), name) || raise NotFoundError.new("DuckLake view #{schema_name}.#{name} not found")
          @c.seen(view.view_id)
          view
        end

        # Tables and views share their names.
        private def entry_exists?(schema : SchemaInfo, name : String, except : Int64? = nil) : Bool
          @catalog.find_tables(@conn, schema, @id).any? { |table| table.table_id != except && SQL.same_name?(table.name, name) } ||
            @catalog.find_views(@conn, schema, @id).any? { |view| view.view_id != except && SQL.same_name?(view.name, name) }
        end

        private def check_version(column : ColumnInfo) : Nil
          return unless @catalog.version == "1.0"
          type = column.leaves.find { |leaf| ADDED_TYPES.includes?(leaf.type) } || return
          raise Arrow::UnsupportedError.new("DuckLake 1.0 catalogs have no type #{type.type}; open this one with migrate: true")
        end

        private def directory_name(name : String, uuid : String) : String
          name.size <= MAX_DIRECTORY_NAME && name.matches?(/\A[a-zA-Z0-9_-]+\z/) ? "#{name}/" : "#{uuid}/"
        end

        private def drop(table : TableInfo) : Nil
          %w(ducklake_table ducklake_partition_info ducklake_column ducklake_column_tag ducklake_data_file ducklake_delete_file ducklake_sort_info).each do |name|
            @c.finish(name, "table_id", table.table_id)
          end
          @c.finish("ducklake_tag", "object_id", table.table_id)
          @c.seen(table.table_id)
          @c.dropped("dropped_table", table.table_id)
        end

        private def drop(view : ViewInfo) : Nil
          @c.finish("ducklake_view", "view_id", view.view_id)
          @c.finish("ducklake_tag", "object_id", view.view_id)
          @c.finish("ducklake_view_column_tag", "view_id", view.view_id) if @conn.table_exists?("ducklake_view_column_tag")
          @c.seen(view.view_id)
          @c.dropped("dropped_view", view.view_id)
        end

        private def drop(entry : MacroInfo) : Nil
          @c.finish("ducklake_macro", "macro_id", entry.macro_id)
          @c.seen(entry.macro_id)
          @c.dropped(entry.table_macro ? "dropped_table_macro" : "dropped_scalar_macro", entry.macro_id)
        end

        private def insert_view(schema : SchemaInfo, id : Int64, uuid : String, name : String, sql : String, dialect : String, aliases : Array(String)) : Nil
          @c.insert("ducklake_view", {
            "view_id" => id, "view_uuid" => uuid, "begin_snapshot" => @id, "schema_id" => schema.schema_id, "view_name" => name,
            "dialect" => dialect, "sql" => sql, "column_aliases" => aliases.join(',') { |entry| SQL.quote(entry) },
          })
          @c.created("created_view", id, schema.names + [name])
          @c.schema_changed
        end

        private def insert_columns(table_id : Int64, column : ColumnInfo) : Nil
          column.tree.each { |part| insert_column(table_id, part, part.column_id) }
        end

        private def insert_column(table_id : Int64, column : ColumnInfo, order : Int64) : Nil
          @c.insert("ducklake_column", {
            "column_id" => column.column_id, "begin_snapshot" => @id, "table_id" => table_id, "column_order" => order, "column_name" => column.name,
            "column_type" => column.type, "initial_default" => column.initial_default, "default_value" => column.default_value || "NULL",
            "nulls_allowed" => column.nullable?, "parent_column" => column.parent_column, "default_value_type" => column.default_value_type,
            "default_value_dialect" => column.default_value_dialect || "duckdb",
          })
        end

        private def replace_column(state : TableState, column : ColumnInfo) : Nil
          table_id = state.info.table_id
          order = @conn.query_one?("SELECT column_order FROM ducklake_column WHERE table_id = ? AND column_id = ? AND end_snapshot IS NULL", [table_id, column.column_id] of Value).not_nil![0]
          @conn.exec("UPDATE ducklake_column SET end_snapshot = ? WHERE table_id = ? AND column_id = ? AND end_snapshot IS NULL", [@id, table_id, column.column_id] of Value)
          insert_column(table_id, column, SQL.int(order))
        end

        # The text of a bound of the old type can be another value in the new type.
        private def retype_stats(table_id : Int64, old : ColumnInfo, new : ColumnInfo) : Nil
          from, to = old.arrow_type, new.arrow_type
          return unless from.kind.float32? || from.kind.timestamp? || from.kind.date32?
          {"ducklake_file_column_stats", "ducklake_table_column_stats"}.each do |table|
            {"min_value", "max_value"}.each do |bound|
              @conn.query("SELECT DISTINCT #{bound} FROM #{table} WHERE table_id = ? AND column_id = ? AND #{bound} IS NOT NULL", [table_id, old.column_id] of Value).each do |row|
                text = SQL.str(row[0])
                changed = Text.parse?(text, old).try { |value| Convert.scalar(value, from, to) }.try { |value| Text.format(value, new) }
                next if changed == text
                @conn.exec("UPDATE #{table} SET #{bound} = ? WHERE table_id = ? AND column_id = ? AND #{bound} = ?", [changed, table_id, old.column_id, text] of Value)
              end
            end
          end
        end

        private def partition_fields(columns : Array(ColumnInfo), keys : Array(String)) : Array(PartitionField)
          fields = keys.map do |key|
            transform, column = partition_field(columns, key)
            Transform.validate!(transform, column)
            PartitionField.new(column.column_id, transform)
          end
          raise ArgumentError.new("A partition key is repeated") unless fields.uniq.size == fields.size
          fields
        end

        private def partition_field(columns : Array(ColumnInfo), key : String) : {String, ColumnInfo}
          return {"identity", named_column(columns, key)} if columns.any? { |column| SQL.same_name?(column.name, key) }
          match = key.match(/\A\s*(\w+)\s*\(\s*(?:(\d+)\s*,\s*)?(.+?)\s*\)\s*\z/) || raise NotFoundError.new("Column #{key.inspect} does not exist")
          name = match[1].downcase
          text = match[3]
          text = text[1..-2].gsub("\"\"", '"') if text.size > 1 && text.starts_with?('"') && text.ends_with?('"')
          {match[2]? ? "#{name}(#{match[2]})" : name, named_column(columns, text)}
        end

        private def named_column(columns : Array(ColumnInfo), name : String) : ColumnInfo
          columns.find { |column| column.name == name } || columns.find { |column| SQL.same_name?(column.name, name) } || raise NotFoundError.new("Column #{name.inspect} does not exist")
        end

        private def insert_partition(table_id : Int64, fields : Array(PartitionField)) : Nil
          @c.finish("ducklake_partition_info", "table_id", table_id)
          id = @c.catalog_id
          @c.insert("ducklake_partition_info", {"partition_id" => id, "table_id" => table_id, "begin_snapshot" => @id})
          fields.each_with_index do |field, i|
            @c.insert("ducklake_partition_column", {"partition_id" => id, "table_id" => table_id, "partition_key_index" => i.to_i64, "column_id" => field.column_id, "transform" => field.transform})
          end
        end

        private def checked_sort_keys(columns : Array(ColumnInfo), keys : Enumerable) : Array(SortKey)
          keys.map { |key| key.is_a?(SortKey) ? key : SortKey.new(identifier(named_column(columns, key).name)) }.to_a
        end

        private def identifier(name : String) : String
          name.matches?(/\A[a-z_][a-z0-9_]*\z/) ? name : SQL.quote(name)
        end

        private def simple_key?(key : SortKey, name : String) : Bool
          SQL.same_name?(key.expression, name) || SQL.same_name?(key.expression, SQL.quote(name))
        end

        # Returns `true` if an SQL expression seems to use the column `name`.
        private def mentions?(expression : String, name : String) : Bool
          expression.downcase.includes?(SQL.quote(name).downcase) || expression.matches?(/(?<![\w"'])#{Regex.escape(name)}(?![\w"'])/i)
        end

        private def replace_sort_keys(table_id : Int64, keys : Array(SortKey)) : Nil
          @c.finish("ducklake_sort_info", "table_id", table_id)
          insert_sort_keys(table_id, keys) unless keys.empty?
        end

        private def insert_sort_keys(table_id : Int64, keys : Array(SortKey)) : Nil
          id = @c.catalog_id
          @c.insert("ducklake_sort_info", {"sort_id" => id, "table_id" => table_id, "begin_snapshot" => @id})
          keys.each_with_index do |key, i|
            @c.insert("ducklake_sort_expression", {
              "sort_id" => id, "table_id" => table_id, "sort_key_index" => i.to_i64, "expression" => key.expression, "dialect" => key.dialect,
              "sort_direction" => key.descending ? "DESC" : "ASC", "null_order" => key.nulls_first ? "NULLS_FIRST" : "NULLS_LAST",
            })
          end
        end

        private def insert_tag(table : String, object : Hash(String, Value), key : String, value : String?) : Nil
          condition = object.keys.join(" AND ") { |column| "#{column} = ?" }
          args = [@id] of Value
          args.concat(object.values) << key
          @conn.exec("UPDATE #{table} SET end_snapshot = ? WHERE #{condition} AND #{SQL.quote("key")} = ? AND end_snapshot IS NULL", args)
          @c.insert(table, object.merge({"begin_snapshot" => @id.as(Value), "key" => key.as(Value), "value" => value.as(Value)})) if value
        end
      end
    end
  end
end
