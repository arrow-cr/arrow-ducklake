module Arrow
  module DuckLake
    module SQL
      # :nodoc:
      #
      # Describes Parquet files that were not written for the lake, so that a table can take them over.
      class FileAdder
        # Whether columns come from `key=value` directories: always, never, or `nil` if there are any.
        def initialize(@catalog : Catalog, @state : TableState, @settings : Settings, @pool : Arrow::MemoryPool,
                       @allow_missing : Bool, @ignore_extra : Bool, @hive : Bool?)
        end

        # Checks the file at `path` against the table and reads it to collect statistics.
        def describe(path : String) : NewFile
          storage = @catalog.storage
          raise Arrow::UnsupportedError.new("Cannot add files to an encrypted lake, since they have no key of their own") if storage.encrypts?
          key = storage.key(path)
          size = begin
            storage.size(path)
          rescue ex : NotFoundError
            raise NotFoundError.new("Parquet file #{path.inspect} does not exist", cause: ex)
          end
          footer = Footer.read(storage.store, key, size)
          mapping, sizes = map(path, footer)
          info = DataFileInfo.new(0_i64, @state.snapshot.snapshot_id, nil, path, footer.metadata.num_rows, size, footer.footer_size, nil, nil, 0_i64, nil)
          stats, partition = read(info, mapping)
          stats = stats.reject { |entry| @settings.skip_stats_columns.includes?(entry.column_id) }.map(&.copy_with_size(sizes))
          file = NewFile.new(path, info.record_count, size, footer.footer_size, footer.metadata.row_groups.size, stats, partition)
          file.mapping = mapping
          file
        end

        # Finds the source of each column of the table, and the compressed size of it by column.
        private def map(path : String, footer : Footer::Info) : {Array(FileReader::MappedColumn), Hash(Int64, Int64)}
          mapping = [] of FileReader::MappedColumn
          sizes = {} of Int64 => Int64
          hive = @hive == false ? {} of String => String : hive_keys(path)
          used = Set(Int32).new
          @state.columns.each do |column|
            index = footer.schema.fields.index { |field| field.name == column.name } ||
                    footer.schema.fields.index { |field| field.name.compare(column.name, case_insensitive: true) == 0 }
            used << index if index
            if name = hive[column.name.downcase]?
              mapping << FileReader::MappedColumn.new(name, column.column_id, true)
            elsif index
              mapping << mapped(path, column, footer.schema[index], column.name, leaf_index(footer.schema, index), footer, sizes)
            elsif !@allow_missing
              raise Arrow::SchemaError.new("Parquet file #{path.inspect} has no column #{column.name.inspect}; set allow_missing to read its default instead")
            end
          end
          unless @ignore_extra
            footer.schema.fields.each_with_index do |field, i|
              next if used.includes?(i)
              raise Arrow::SchemaError.new("DuckLake table #{@state.info.name.inspect} has no column for #{field.name.inspect} in #{path.inspect}; set ignore_extra_columns to leave it out")
            end
          end
          {mapping, sizes}
        end

        # Finds the sources of `column` and its fields in `field`, whose first leaf is `leaf`.
        private def mapped(path : String, column : ColumnInfo, field : Arrow::Field, name : String, leaf : Int32, footer : Footer::Info, sizes : Hash(Int64, Int64)) : FileReader::MappedColumn
          children = [] of FileReader::MappedColumn
          type = field.data_type
          case column.type
          when "struct"
            mismatch(path, name, type, column) unless type.struct?
            fields = type.child_fields.not_nil!
            used = Set(Int32).new
            column.children.each do |child|
              if index = Reshape.index(fields, child.name)
                used << index
                children << mapped(path, child, fields[index], "#{name}.#{child.name}", leaf + leaves(fields.first(index)), footer, sizes)
              elsif !@allow_missing
                raise Arrow::SchemaError.new("Parquet file #{path.inspect} has no field #{child.name.inspect} in column #{name.inspect}; set allow_missing to read its default instead")
              end
            end
            unless @ignore_extra || used.size == fields.size
              extra = fields.each_with_index.find! { |_, i| !used.includes?(i) }[0].name
              raise Arrow::SchemaError.new("DuckLake table #{@state.info.name.inspect} has no field #{extra.inspect} in column #{name.inspect} for #{path.inspect}; set ignore_extra_columns to leave it out")
            end
          when "list"
            mismatch(path, name, type, column) unless type.list?
            children << mapped(path, column.children[0], type.child_field, "#{name}.element", leaf, footer, sizes).copy_with(source_name: "list")
          when "map"
            mismatch(path, name, type, column) unless type.map?
            children << mapped(path, column.children[0], type.child_field(0), "#{name}.key", leaf, footer, sizes).copy_with(source_name: "key")
            children << mapped(path, column.children[1], type.child_field(1), "#{name}.value", leaf + leaves([type.child_field(0)]), footer, sizes).copy_with(source_name: "value")
          else
            check_type(path, name, column, type)
            sizes[column.column_id] = footer.metadata.row_groups.sum(0_i64) do |group|
              (leaf...leaf + leaves([field])).sum(0_i64) { |i| group.columns[i]?.try(&.total_compressed_size) || 0_i64 }
            end
          end
          FileReader::MappedColumn.new(field.name, column.column_id, false, children)
        end

        private def leaf_index(schema : Arrow::Schema, index : Int32) : Int32
          leaves(schema.fields.first(index))
        end

        # Number of Parquet columns that `fields` have.
        private def leaves(fields : Array(Arrow::Field)) : Int32
          fields.sum(0) { |field| field.data_type.struct? || field.data_type.list_like? || field.data_type.map? ? leaves(field.data_type.child_fields || [] of Arrow::Field) : 1 }
        end

        private def check_type(path : String, name : String, column : ColumnInfo, from : Arrow::DataType) : Nil
          to = column.arrow_type
          # Parquet has no seconds
          return if column.type == "timestamp_s" && from.kind.timestamp? && from.timezone.nil?
          return if Convert.widening?(from, to)
          mismatch(path, name, from, column)
        end

        private def mismatch(path : String, name : String, from : Arrow::DataType, column : ColumnInfo) : NoReturn
          raise Arrow::SchemaError.new("Column #{name.inspect} of #{path.inspect} has type #{from}, the DuckLake table has #{column.arrow_type}")
        end

        # Names of the partition directories in `path`, by their name in lower case.
        private def hive_keys(path : String) : Hash(String, String)
          keys = {} of String => String
          path.split('/')[0..-2].each do |part|
            name, separator, _ = part.partition('=')
            keys[URI.decode(name).downcase] = URI.decode(name) unless separator.empty?
          end
          keys
        end

        # Reads the rows for the statistics, and for the partition if all rows belong to one.
        private def read(info : DataFileInfo, mapping : Array(FileReader::MappedColumn)) : {Array(FileStats), {Int64, Array(String?)}?}
          reader = FileReader.new(@catalog, @state, [info], { {0_i64, mapping} }.to_h)
          spec = @state.partition
          keys = spec ? @state.partition_columns.map { |column| {@state.columns.index! { |other| other.column_id == column.column_id }, column} } : [] of {Int32, ColumnInfo}
          values : Array(String?)? = nil
          single = !spec.nil?
          parts = [] of Array(FileStats)
          rows = 0_i64
          stream = reader.open(info, @state.columns, @pool)
          begin
            while batch = stream.next_batch
              begin
                rows += batch.physical_row_count
                parts << Stats.collect(@state.columns, [batch])
                parts = [TableStats.merged(parts, @state.columns)] if parts.size > 64
                next unless single && spec
                batch.physical_row_count.times do |row|
                  current = keys.map_with_index { |(index, column), i| Transform.text(spec.fields[i].transform, Scalars.get(batch[index], row), column).as(String?) }
                  values ||= current
                  break single = false unless values == current
                end
              ensure
                batch.release
              end
            end
          ensure
            stream.close
          end
          raise DuckLakeError.new("Parquet file #{info.path.inspect} has #{rows} rows instead of #{info.record_count}") unless rows == info.record_count
          stats = parts.empty? ? Stats.collect(@state.columns, [] of Arrow::RecordBatch) : TableStats.merged(parts, @state.columns)
          @state.columns.each do |column|
            next if column.nullable? || stats.none? { |entry| entry.column_id == column.column_id && entry.null_count != 0 }
            raise Arrow::SchemaError.new("Parquet file #{info.path.inspect} has null values for the required column #{column.name.inspect}")
          end
          {stats, spec && single && (found = values) ? {spec.partition_id, found} : nil}
        end
      end

      class TableEditor
        # Takes over Parquet files, see `Table#add_files`.
        def add_files(paths : Array(String), allow_missing : Bool = false, ignore_extra_columns : Bool = false, hive_partitioning : Bool? = nil) : Nil
          @change.claims.append(table_id)
          adder = FileAdder.new(@catalog, @state, @change.settings, @pool, allow_missing, ignore_extra_columns, hive_partitioning)
          paths.uniq { |path| Storage.normal_path(path) }.each do |path|
            path = @catalog.storage.lasting(path)
            file = adder.describe(path)
            next if file.record_count == 0
            @change.files << file
            @change.inserted += file.record_count
          end
        end
      end

      class Table
        # Adds existing Parquet files to the table without copying them, like DuckDB's
        # `ducklake_add_data_files`. Paths are full paths or URLs in the object store of the lake.
        #
        # Columns are matched by name. A column that a file does not have comes from a
        # `column=value` directory in its path, or is filled with the default of the column if
        # `allow_missing`. The files are read once, for their statistics.
        #
        # The files belong to the lake from then on: upkeep can delete them once their rows are
        # deleted or moved to other files.
        def add_files(paths : Array(String), allow_missing : Bool = false, ignore_extra_columns : Bool = false, hive_partitioning : Bool? = nil, pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : ChangeResult
          change(pool) { |change| change.add_files(paths, allow_missing, ignore_extra_columns, hive_partitioning) }
        end
      end
    end
  end
end
