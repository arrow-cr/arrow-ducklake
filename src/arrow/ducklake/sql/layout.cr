module Arrow
  module DuckLake
    module SQL
      # The metadata tables of the DuckLake specification and their upgrades between versions.
      module Layout
        extend self

        # Version of new catalogs.
        VERSION = "1.1"

        # Versions that are read and written as they are.
        CURRENT_VERSIONS = {"1.0", "1.1"}

        # Versions that `migrate: true` upgrades.
        OLD_VERSIONS = {"0.1", "0.2", "0.3-dev1", "0.3", "0.4-dev1", "0.4", "1.1-dev1"}

        private I = ColumnKind::BigInt
        private T = ColumnKind::Text
        private B = ColumnKind::Boolean
        private U = ColumnKind::UUID
        private Z = ColumnKind::TimestampTZ

        # Columns of every metadata table of the current version, in order.
        TABLES = {
          "ducklake_metadata"                     => [{"key", T}, {"value", T}, {"scope", T}, {"scope_id", I}],
          "ducklake_snapshot"                     => [{"snapshot_id", I}, {"snapshot_time", Z}, {"schema_version", I}, {"next_catalog_id", I}, {"next_file_id", I}],
          "ducklake_snapshot_changes"             => [{"snapshot_id", I}, {"changes_made", T}, {"author", T}, {"commit_message", T}, {"commit_extra_info", T}],
          "ducklake_schema"                       => [{"schema_id", I}, {"schema_uuid", U}, {"begin_snapshot", I}, {"end_snapshot", I}, {"schema_name", T}, {"path", T}, {"path_is_relative", B}, {"parent_schema_id", I}],
          "ducklake_table"                        => [{"table_id", I}, {"table_uuid", U}, {"begin_snapshot", I}, {"end_snapshot", I}, {"schema_id", I}, {"table_name", T}, {"path", T}, {"path_is_relative", B}],
          "ducklake_view"                         => [{"view_id", I}, {"view_uuid", U}, {"begin_snapshot", I}, {"end_snapshot", I}, {"schema_id", I}, {"view_name", T}, {"dialect", T}, {"sql", T}, {"column_aliases", T}],
          "ducklake_tag"                          => [{"object_id", I}, {"begin_snapshot", I}, {"end_snapshot", I}, {"key", T}, {"value", T}],
          "ducklake_column_tag"                   => [{"table_id", I}, {"column_id", I}, {"begin_snapshot", I}, {"end_snapshot", I}, {"key", T}, {"value", T}],
          "ducklake_view_column_tag"              => [{"view_id", I}, {"column_name", T}, {"begin_snapshot", I}, {"end_snapshot", I}, {"key", T}, {"value", T}],
          "ducklake_data_file"                    => [{"data_file_id", I}, {"table_id", I}, {"begin_snapshot", I}, {"end_snapshot", I}, {"file_order", I}, {"path", T}, {"path_is_relative", B}, {"file_format", T}, {"record_count", I}, {"file_size_bytes", I}, {"footer_size", I}, {"row_id_start", I}, {"partition_id", I}, {"encryption_key", T}, {"mapping_id", I}, {"partial_max", I}, {"row_group_count", I}],
          "ducklake_file_column_stats"            => [{"data_file_id", I}, {"table_id", I}, {"column_id", I}, {"column_size_bytes", I}, {"value_count", I}, {"null_count", I}, {"min_value", T}, {"max_value", T}, {"contains_nan", B}, {"extra_stats", T}, {"min_is_exact", B}, {"max_is_exact", B}],
          "ducklake_file_variant_stats"           => [{"data_file_id", I}, {"table_id", I}, {"column_id", I}, {"variant_path", T}, {"shredded_type", T}, {"column_size_bytes", I}, {"value_count", I}, {"null_count", I}, {"min_value", T}, {"max_value", T}, {"contains_nan", B}, {"extra_stats", T}],
          "ducklake_delete_file"                  => [{"delete_file_id", I}, {"table_id", I}, {"begin_snapshot", I}, {"end_snapshot", I}, {"data_file_id", I}, {"path", T}, {"path_is_relative", B}, {"format", T}, {"delete_count", I}, {"file_size_bytes", I}, {"footer_size", I}, {"encryption_key", T}, {"partial_max", I}, {"row_group_count", I}],
          "ducklake_column"                       => [{"column_id", I}, {"begin_snapshot", I}, {"end_snapshot", I}, {"table_id", I}, {"column_order", I}, {"column_name", T}, {"column_type", T}, {"initial_default", T}, {"default_value", T}, {"nulls_allowed", B}, {"parent_column", I}, {"default_value_type", T}, {"default_value_dialect", T}],
          "ducklake_table_stats"                  => [{"table_id", I}, {"record_count", I}, {"next_row_id", I}, {"file_size_bytes", I}],
          "ducklake_table_column_stats"           => [{"table_id", I}, {"column_id", I}, {"contains_null", B}, {"contains_nan", B}, {"min_value", T}, {"max_value", T}, {"extra_stats", T}, {"min_is_exact", B}, {"max_is_exact", B}],
          "ducklake_partition_info"               => [{"partition_id", I}, {"table_id", I}, {"begin_snapshot", I}, {"end_snapshot", I}],
          "ducklake_partition_column"             => [{"partition_id", I}, {"table_id", I}, {"partition_key_index", I}, {"column_id", I}, {"transform", T}],
          "ducklake_file_partition_value"         => [{"data_file_id", I}, {"table_id", I}, {"partition_key_index", I}, {"partition_value", T}],
          "ducklake_files_scheduled_for_deletion" => [{"data_file_id", I}, {"path", T}, {"path_is_relative", B}, {"schedule_start", Z}],
          "ducklake_inlined_data_tables"          => [{"table_id", I}, {"table_name", T}, {"schema_version", I}],
          "ducklake_column_mapping"               => [{"mapping_id", I}, {"table_id", I}, {"type", T}],
          "ducklake_name_mapping"                 => [{"mapping_id", I}, {"column_id", I}, {"source_name", T}, {"target_field_id", I}, {"parent_column", I}, {"is_partition", B}],
          "ducklake_schema_versions"              => [{"begin_snapshot", I}, {"schema_version", I}, {"table_id", I}],
          "ducklake_macro"                        => [{"schema_id", I}, {"macro_id", I}, {"macro_name", T}, {"begin_snapshot", I}, {"end_snapshot", I}],
          "ducklake_macro_impl"                   => [{"macro_id", I}, {"impl_id", I}, {"dialect", T}, {"sql", T}, {"type", T}],
          "ducklake_macro_parameters"             => [{"macro_id", I}, {"impl_id", I}, {"column_id", I}, {"parameter_name", T}, {"parameter_type", T}, {"default_value", T}, {"default_value_type", T}],
          "ducklake_sort_info"                    => [{"sort_id", I}, {"table_id", I}, {"begin_snapshot", I}, {"end_snapshot", I}],
          "ducklake_sort_expression"              => [{"sort_id", I}, {"table_id", I}, {"sort_key_index", I}, {"expression", T}, {"dialect", T}, {"sort_direction", T}, {"null_order", T}],
        }

        PRIMARY_KEYS = {"ducklake_snapshot", "ducklake_snapshot_changes", "ducklake_schema", "ducklake_data_file", "ducklake_delete_file"}

        # Columns that version 1.1 added.
        ADDED_IN_1_1 = {
          {"ducklake_data_file", "row_group_count"},
          {"ducklake_delete_file", "row_group_count"},
          {"ducklake_file_column_stats", "min_is_exact"},
          {"ducklake_file_column_stats", "max_is_exact"},
          {"ducklake_table_column_stats", "min_is_exact"},
          {"ducklake_table_column_stats", "max_is_exact"},
          {"ducklake_schema", "parent_schema_id"},
        }

        # Creates the metadata tables with an empty schema named `main` at snapshot 0.
        def create(backend : Backend, conn : Connection, data_path : String, encrypted : Bool = false) : Nil
          TABLES.each_key { |name| create_table(backend, conn, name) }
          insert(conn, "ducklake_metadata", ["key", "value"], [
            ["version", VERSION] of Value,
            ["created_by", "arrow-ducklake"] of Value,
            ["data_path", data_path] of Value,
            ["encrypted", encrypted.to_s] of Value,
          ])
          insert(conn, "ducklake_snapshot", ["snapshot_id", "snapshot_time", "schema_version", "next_catalog_id", "next_file_id"], [
            [0_i64, SQL.time_text(Time.utc), 0_i64, 1_i64, 0_i64] of Value,
          ])
          insert(conn, "ducklake_snapshot_changes", ["snapshot_id", "changes_made"], [[0_i64, %(created_schema:"main")] of Value])
          insert(conn, "ducklake_schema", ["schema_id", "schema_uuid", "begin_snapshot", "schema_name", "path", "path_is_relative"], [
            [0_i64, UUID.v7.to_s, 0_i64, "main", "main/", true] of Value,
          ])
        end

        # Upgrades a catalog of version `from` to `VERSION`.
        def migrate(backend : Backend, conn : Connection, from : String) : Nil
          step = Migration.new(backend, conn)
          case from
          when "0.1"             then step.to_0_2
          when "0.2", "0.3-dev1" then step.to_0_3
          when "0.3", "0.4-dev1" then step.to_0_4
          when "0.4"             then step.set_version("1.0")
          when "1.0", "1.1-dev1" then step.to_1_1
          when "1.1"             then return
          else                        raise Arrow::UnsupportedError.new("Cannot migrate DuckLake catalog version #{from.inspect}")
          end
          migrate(backend, conn, step.version)
        end

        # :nodoc:
        def create_table(backend : Backend, conn : Connection, name : String) : Nil
          definitions = TABLES[name].map_with_index do |(column, kind), i|
            "#{SQL.quote(column)} #{backend.ddl_type(kind)}#{" PRIMARY KEY" if i == 0 && PRIMARY_KEYS.includes?(name)}#{" NOT NULL" if name == "ducklake_metadata" && i < 2}"
          end
          conn.exec("CREATE TABLE #{name} (#{definitions.join(", ")})")
        end

        private def insert(conn : Connection, table : String, columns : Array(String), rows : Array(Row)) : Nil
          conn.insert(table, columns, rows)
        end

        # :nodoc:
        class Migration
          getter version : String = ""

          def initialize(@backend : Backend, @conn : Connection)
          end

          def set_version(version : String) : Nil
            @conn.exec("UPDATE ducklake_metadata SET value = ? WHERE key = 'version'", [version] of Value)
            @version = version
          end

          def to_0_2 : Nil
            %w(ducklake_schema ducklake_table).each do |table|
              add(table, "path", "DEFAULT ''")
              add(table, "path_is_relative", "DEFAULT #{true_literal}")
            end
            add("ducklake_metadata", "scope")
            add("ducklake_metadata", "scope_id")
            add("ducklake_data_file", "mapping_id")
            create("ducklake_column_mapping")
            create("ducklake_name_mapping")
            # version 0.1 stored the position of the column
            @conn.query("SELECT DISTINCT partition_id, table_id, partition_key_index, column_id FROM ducklake_partition_column").each do |row|
              columns = @conn.query("SELECT column_id FROM ducklake_column WHERE table_id = ? AND parent_column IS NULL AND end_snapshot IS NULL ORDER BY column_order", [row[1]])
              id = columns[SQL.int(row[3])]?.try(&.first)
              @conn.exec("UPDATE ducklake_partition_column SET column_id = ? WHERE partition_id = ? AND partition_key_index = ?", [id, row[0], row[2]])
            end
            set_version("0.2")
          end

          def to_0_3 : Nil
            add("ducklake_name_mapping", "is_partition", "DEFAULT #{false_literal}")
            %w(author commit_message commit_extra_info).each { |column| add("ducklake_snapshot_changes", column) }
            unless @conn.table_exists?("ducklake_schema_versions")
              @conn.exec("CREATE TABLE ducklake_schema_versions (begin_snapshot BIGINT, schema_version BIGINT)")
            end
            if @conn.query("SELECT 1 FROM ducklake_schema_versions LIMIT 1").empty?
              @conn.exec("INSERT INTO ducklake_schema_versions (begin_snapshot, schema_version) SELECT MIN(snapshot_id), schema_version FROM ducklake_snapshot GROUP BY schema_version")
            end
            if @conn.table_exists?("ducklake_file_column_statistics")
              @conn.exec("ALTER TABLE ducklake_file_column_statistics RENAME TO ducklake_file_column_stats")
            end
            add("ducklake_file_column_stats", "extra_stats")
            add("ducklake_table_column_stats", "extra_stats")
            set_version("0.3")
          end

          def to_0_4 : Nil
            %w(ducklake_macro ducklake_macro_impl ducklake_macro_parameters ducklake_sort_info ducklake_sort_expression ducklake_file_variant_stats).each { |table| create(table) }
            add("ducklake_column", "default_value_type", "DEFAULT 'literal'")
            @conn.exec("UPDATE ducklake_column SET default_value_type = 'literal' WHERE default_value_type IS NULL")
            add("ducklake_column", "default_value_dialect")
            add("ducklake_schema_versions", "table_id")
            add("ducklake_data_file", "partial_max")
            add("ducklake_delete_file", "partial_max")
            if @conn.column_names("ducklake_data_file").includes?("partial_file_info")
              @conn.query("SELECT data_file_id, partial_file_info FROM ducklake_data_file WHERE partial_file_info LIKE '%partial_max:%'").each do |row|
                if match = SQL.str(row[1]).match(/partial_max:(\d+)/)
                  @conn.exec("UPDATE ducklake_data_file SET partial_max = ? WHERE data_file_id = ?", [match[1].to_i64, row[0]] of Value)
                end
              end
              @conn.exec("ALTER TABLE ducklake_data_file DROP COLUMN partial_file_info")
            end
            @conn.exec(<<-SQL)
              INSERT INTO ducklake_schema_versions (table_id, begin_snapshot, schema_version)
              SELECT t.table_id, sv.begin_snapshot, sv.schema_version
              FROM ducklake_schema_versions sv
              JOIN ducklake_table t ON sv.begin_snapshot BETWEEN t.begin_snapshot AND COALESCE(t.end_snapshot, sv.begin_snapshot)
              WHERE sv.table_id IS NULL
              SQL
            @conn.exec("DELETE FROM ducklake_schema_versions WHERE table_id IS NULL")
            set_version("0.4")
          end

          def to_1_1 : Nil
            rename_inlined_columns
            add_inlined_schema_versions
            convert_inlined_types
            restore_field_defaults
            clear_retyped_bounds
            ADDED_IN_1_1.each { |table, column| add(table, column) }
            create("ducklake_view_column_tag")
            set_version("1.1")
          end

          private def true_literal : String
            @backend.ddl_type(ColumnKind::Boolean) == "BOOLEAN" ? "TRUE" : "1"
          end

          private def false_literal : String
            @backend.ddl_type(ColumnKind::Boolean) == "BOOLEAN" ? "FALSE" : "0"
          end

          private def create(table : String) : Nil
            Layout.create_table(@backend, @conn, table) unless @conn.table_exists?(table)
          end

          private def add(table : String, column : String, options : String = "") : Nil
            return if @conn.column_names(table).includes?(column)
            kind = TABLES[table].find! { |name, _| name == column }[1]
            @conn.exec("ALTER TABLE #{table} ADD COLUMN #{SQL.quote(column)} #{@backend.ddl_type(kind)} #{options}")
          end

          private def rename_inlined_columns : Nil
            @conn.query("SELECT table_name FROM ducklake_inlined_data_tables").each do |row|
              table = SQL.str(row[0])
              columns = @conn.column_names(table)
              raise DuckLakeError.new("Inlined data table #{table.inspect} has an unexpected layout") if columns.size < 3
              INLINED_COLUMNS_1_0.each_with_index do |old, i|
                name = INLINED_COLUMNS[i]
                next if columns[i] == name
                raise DuckLakeError.new("Inlined data table #{table.inspect} has an unexpected layout") unless columns[i] == old
                if columns.skip(3).any? { |column| column.compare(name, case_insensitive: true) == 0 }
                  raise ConflictError.new("Inlined data table #{table.inspect} has a user column named #{name.inspect}. Rename that column and flush the inlined data before migrating")
                end
                @conn.exec("ALTER TABLE #{SQL.quote(table)} RENAME COLUMN #{SQL.quote(old)} TO #{SQL.quote(name)}")
              end
            end
          end

          # The commit of an inlined table is only known while the snapshot before that commit exists.
          private def add_inlined_schema_versions : Nil
            @conn.exec(<<-SQL)
              INSERT INTO ducklake_schema_versions (begin_snapshot, schema_version, table_id)
              SELECT DISTINCT commits.snapshot_id, idt.schema_version, idt.table_id
              FROM (
                SELECT snapshot_id, schema_version,
                  LAG(snapshot_id) OVER (ORDER BY snapshot_id ASC) AS previous_snapshot_id,
                  LAG(schema_version) OVER (ORDER BY snapshot_id ASC) AS previous_schema_version
                FROM ducklake_snapshot
              ) commits
              JOIN ducklake_inlined_data_tables idt
                ON idt.schema_version > commits.previous_schema_version AND idt.schema_version <= commits.schema_version
              WHERE commits.previous_snapshot_id = commits.snapshot_id - 1
              AND commits.previous_schema_version < commits.schema_version
              AND NOT EXISTS (
                SELECT 1 FROM ducklake_schema_versions sv
                WHERE sv.table_id = idt.table_id AND sv.schema_version = idt.schema_version
              ) AND (
                SELECT COUNT(*) FROM ducklake_schema_versions sv
                WHERE sv.table_id = idt.table_id AND sv.begin_snapshot <= commits.snapshot_id
              ) > 1
              SQL
          end

          private def convert_inlined_types : Nil
            @conn.query("SELECT table_name, table_id, schema_version FROM ducklake_inlined_data_tables").each do |row|
              rows = @conn.query(<<-SQL, [row[1], row[2]])
                SELECT c.column_name, c.column_type FROM ducklake_column c
                JOIN ducklake_schema_versions v ON v.table_id = c.table_id AND c.begin_snapshot <= v.begin_snapshot AND (c.end_snapshot IS NULL OR c.end_snapshot > v.begin_snapshot)
                WHERE c.parent_column IS NULL AND c.table_id = ? AND v.schema_version = ?
                SQL
              @backend.convert_inlined(@conn, SQL.str(row[0]), rows.to_h { |entry| {SQL.str(entry[0]), SQL.str(entry[1])} })
            end
          end

          # The defaults of a struct field cannot change, so a later row without them lost them in a rename.
          private def restore_field_defaults : Nil
            assignments = %w(initial_default default_value default_value_type default_value_dialect).join(", ") do |column|
              "#{column} = (SELECT original.#{column} #{ORIGINAL_FIELD})"
            end
            @conn.exec(<<-SQL)
              UPDATE ducklake_column SET #{assignments}
              WHERE parent_column IS NOT NULL AND initial_default IS NULL AND EXISTS (SELECT 1 #{ORIGINAL_FIELD})
              SQL
          end

          ORIGINAL_FIELD = <<-SQL
            FROM ducklake_column AS original
            WHERE original.table_id = ducklake_column.table_id AND original.column_id = ducklake_column.column_id
            AND original.initial_default IS NOT NULL AND original.begin_snapshot = (
              SELECT MAX(earlier.begin_snapshot) FROM ducklake_column AS earlier
              WHERE earlier.table_id = ducklake_column.table_id AND earlier.column_id = ducklake_column.column_id
              AND earlier.initial_default IS NOT NULL AND earlier.begin_snapshot < ducklake_column.begin_snapshot
            )
            SQL

          # Older versions kept the bounds of a file in its own type across type changes and for
          # added files. The history does not tell those types, so the bounds become unknown.
          private def clear_retyped_bounds : Nil
            has_type = ->(types : String) { "(table_id, column_id) IN (SELECT table_id, column_id FROM ducklake_column WHERE column_type IN (#{types}))" }
            double = has_type.call("'float64'")
            retyped = "(table_id, column_id) IN (SELECT table_id, column_id FROM ducklake_column WHERE column_type <> 'float64')"
            timestamps = has_type.call("'timestamp', 'timestamp_ms', 'timestamp_s', 'timestamptz'")
            added_file = "data_file_id IN (SELECT data_file_id FROM ducklake_data_file WHERE mapping_id IS NOT NULL)"
            added_table = "table_id IN (SELECT table_id FROM ducklake_data_file WHERE mapping_id IS NOT NULL)"
            @conn.exec("UPDATE ducklake_file_column_stats SET min_value = NULL, max_value = NULL WHERE (#{double} AND (#{retyped} OR #{added_file})) OR (#{timestamps} AND #{added_file})")
            @conn.exec("UPDATE ducklake_table_column_stats SET min_value = NULL, max_value = NULL WHERE (#{double} AND (#{retyped} OR #{added_table})) OR (#{timestamps} AND #{added_table})")
          end
        end
      end

      # Names of the first three columns of an inlined data table since version 1.1.
      INLINED_COLUMNS = {"_ducklake_row_id", "_ducklake_begin_snapshot", "_ducklake_end_snapshot"}

      # Names of the first three columns of an inlined data table in version 1.0.
      INLINED_COLUMNS_1_0 = {"row_id", "begin_snapshot", "end_snapshot"}

      # :nodoc:
      #
      # Formats a commit time for the catalog.
      def self.time_text(time : Time) : String
        time.to_utc.to_s("%Y-%m-%d %H:%M:%S.%6N+00")
      end

      # :nodoc:
      #
      # Parses a commit time of the catalog.
      def self.time(value : Value) : Time
        micros = Text.parse(str(value), Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond, "UTC")).as(Int64)
        Time.unix(micros // 1_000_000) + (micros % 1_000_000).microseconds
      rescue ex : ArgumentError | TypeCastError
        raise DuckLakeError.new("Corrupt DuckLake catalog: invalid time #{value.inspect}", cause: ex)
      end
    end
  end
end
