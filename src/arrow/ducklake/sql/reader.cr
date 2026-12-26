module Arrow
  module DuckLake
    module SQL
      # :nodoc:
      #
      # Reads the data files of a table in terms of its current columns.
      class FileReader
        # A column that a file has, under `name` and with `type`. For nested columns, `parts` tells
        # where the fields come from, and for a field `index` is its place in the struct.
        record Present, name : String, type : Arrow::DataType, parts : Array(Source) = [] of Source, index : Int32 = 0 do
          # Returns `true` if every field is where the table has it.
          def identity? : Bool
            @parts.each_with_index.all? { |part, i| part.is_a?(Present) && (part.index == i || !@type.struct?) && part.identity? } &&
              (!@type.struct? || @parts.empty? || @parts.size == @type.struct_fields.size)
          end

          def at(index : Int32) : Present
            copy_with(index: index)
          end
        end

        # A column that a file does not have, whose rows all have `value`.
        record Constant, value : Scalar

        alias Source = Present | Constant

        # A name mapping entry for a column, with those of its fields.
        record MappedColumn, source_name : String, column_id : Int64, partition : Bool, children : Array(MappedColumn) = [] of MappedColumn

        getter state : TableState
        @maps : Hash(Int64, Array(MappedColumn))
        @by_name : Bool

        def initialize(@catalog : Catalog, @state, files : Array(DataFileInfo), @maps)
          @by_name = names_suffice?(files)
        end

        # Loads the name mappings that `files` use.
        def self.maps(conn : Connection, files : Array(DataFileInfo)) : Hash(Int64, Array(MappedColumn))
          result = {} of Int64 => Array(MappedColumn)
          files.compact_map(&.mapping_id).uniq!.each do |id|
            rows = conn.query("SELECT source_name, target_field_id, is_partition, column_id, parent_column FROM ducklake_name_mapping WHERE mapping_id = ?", [id] of Value)
            result[id] = mapped_columns(rows.group_by { |row| SQL.int?(row[4]) }, nil, 0)
          end
          result
        end

        # :nodoc:
        def self.mapped_columns(rows : Hash(Int64?, Array(Row)), parent : Int64?, depth : Int32) : Array(MappedColumn)
          raise DuckLakeError.new("Corrupt DuckLake catalog: a name mapping has more than 64 levels") if depth > 64
          (rows[parent]? || [] of Row).map do |row|
            children = rows.has_key?(SQL.int(row[3])) ? mapped_columns(rows, SQL.int(row[3]), depth + 1) : [] of MappedColumn
            MappedColumn.new(SQL.str(row[0]), SQL.int(row[1]), SQL.bool(row[2]), children)
          end
        end

        # Returns `true` if every file surely has the current columns under their current names and
        # types. Then footers are not needed.
        def by_name? : Bool
          @by_name
        end

        # Types that files can hold as another one: DuckDB writes seconds as microseconds, and 128-bit
        # integers as doubles, and a Variant can be shredded.
        private STORED_OTHERWISE = {"timestamp_s", "int128", "uint128", "variant", "struct", "list", "map"}

        private def names_suffice?(files : Array(DataFileInfo)) : Bool
          # A rewritten file can be newer than a change and still have the columns from before it.
          return false if !@state.pristine? || files.any?(&.mapping_id)
          oldest = files.min_of?(&.begin_snapshot) || Int64::MAX
          # The transaction that created the table can have changed it after writing a file.
          return false if oldest <= @state.info.begin_snapshot
          versions = @state.versions
          return false unless versions.size == versions.map(&.column_id).uniq!.size
          return false unless versions.size == versions.map(&.name.downcase).uniq!.size
          # An older file can have the column under a name that expired with its snapshots.
          @state.columns.none? { |column| STORED_OTHERWISE.includes?(column.type) || column.begin_snapshot > oldest }
        end

        # Loads the footers of `files` ahead of `#sources`.
        def prepare(files : Array(DataFileInfo)) : Nil
          return if @by_name
          @catalog.footers.load(files.map { |file| {@catalog.storage.key(file.path), file.file_size_bytes, file.footer_size} })
        end

        def footer(file : DataFileInfo) : Footer::Info
          @catalog.footers.get(@catalog.storage.key(file.path), file.file_size_bytes, file.footer_size)
        end

        # Returns where each of `columns` comes from in `file`.
        def sources(file : DataFileInfo, columns : Array(ColumnInfo)) : Array(Source)
          return columns.map { |column| Present.new(column.name, column.arrow_type).as(Source) } if @by_name
          info = footer(file)
          map = file.mapping_id.try { |id| @maps[id]? }
          position = nil
          columns.map do |column|
            if map
              mapped(file, info.schema.fields, map, column)
            elsif info.field_ids?
              present(info, info.index(column.column_id), column) || missing(column)
            else
              position ||= @state.versions.select(&.visible_at?(file.begin_snapshot)).map(&.column_id)
              index = position.index(column.column_id)
              present(info, index && index < info.schema.size ? index : nil, column) || missing(column)
            end
          end
        end

        private def present(info : Footer::Info, index : Int32?, column : ColumnInfo) : Source?
          present(info.schema[index], column) { |fields, child| by_id(fields, child) } if index
        end

        private def by_id(fields : Array(Arrow::Field), column : ColumnInfo) : Int32?
          fields.index { |field| Footer.field_id(field) == column.column_id }
        end

        # Describes `field` of a file as the source of `column`. The block finds the field of a struct
        # that a field of the column comes from.
        private def present(field : Arrow::Field, column : ColumnInfo, &block : Array(Arrow::Field), ColumnInfo -> Int32?) : Present
          type = field.data_type
          parts = [] of Source
          case column.type
          when "struct"
            mismatch(field, column) unless type.struct?
            fields = type.child_fields.not_nil!
            column.children.each do |child|
              index = block.call(fields, child)
              parts << (index ? present(fields[index], child, &block).at(index) : missing(child))
            end
          when "list"
            mismatch(field, column) unless type.list?
            parts << present(type.child_field, column.children[0], &block)
          when "map"
            mismatch(field, column) unless type.map?
            2.times { |i| parts << present(type.child_field(i), column.children[i], &block) }
          when "variant"
            mismatch(field, column) unless type.struct?
          else
            mismatch(field, column) if type.nested?
          end
          Present.new(field.name, type, parts)
        end

        private def mismatch(field : Arrow::Field, column : ColumnInfo) : NoReturn
          raise DuckLakeError.new("DuckLake column #{column.name.inspect} is of type #{column.type}, but #{field.data_type} in a data file")
        end

        private def missing(column : ColumnInfo) : Source
          Constant.new(Reshape.initial(column))
        end

        private def mapped(file : DataFileInfo, fields : Array(Arrow::Field), map : Array(MappedColumn), column : ColumnInfo) : Source
          entry = map.find { |candidate| candidate.column_id == column.column_id }
          return missing(column) unless entry
          if entry.partition
            value = hive_value(file.path, entry.source_name)
            return Constant.new(value.nil? ? nil : Text.parse(value, column))
          end
          index = Reshape.index(fields, entry.source_name)
          return missing(column) unless index
          names = {} of Int64 => String
          collect_names(entry, names)
          present(fields[index], column) do |children, child|
            names[child.column_id]?.try { |name| Reshape.index(children, name) }
          end
        end

        private def collect_names(entry : MappedColumn, names : Hash(Int64, String)) : Nil
          names[entry.column_id] = entry.source_name
          entry.children.each { |child| collect_names(child, names) }
        end

        private def hive_value(path : String, key : String) : String?
          path.split('/')[0..-2].reverse_each do |part|
            name, separator, value = part.partition('=')
            next if separator.empty? || URI.decode(name).compare(key, case_insensitive: true) != 0
            return value == "__HIVE_DEFAULT_PARTITION__" ? nil : URI.decode(value)
          end
          nil
        end

        # Opens the rows of one file in order, without applying deletes. The batches have `columns`,
        # then the row id if `row_ids`, then the snapshot that inserted the row if `snapshots`.
        def open(file : DataFileInfo, columns : Array(ColumnInfo), pool : Arrow::MemoryPool, row_ids : Bool = false, snapshots : Bool = false) : Arrow::BatchStream
          fields = columns.map(&.arrow_field.with_nullable(true))
          sources = sources(file, columns)
          if row_ids
            fields << Arrow::Field.new(Footer::ROW_ID_NAME, Arrow::DataType.int64)
            sources << internal(file, Footer::ROW_ID, Footer::ROW_ID_NAME)
          end
          if snapshots
            fields << Arrow::Field.new(Footer::SNAPSHOT_ID_NAME, Arrow::DataType.int64)
            sources << internal(file, Footer::SNAPSHOT_ID, Footer::SNAPSHOT_ID_NAME)
          end
          schema = Arrow::Schema.new(fields)
          extra = {row_ids, snapshots}.count(true)
          columns += Array(ColumnInfo).new(extra) { INTERNAL } if extra > 0
          stream = Segment.new(@catalog, schema, columns, sources, [task(file, sources)]).open_stream(pool, nil, false)
          return stream unless row_ids || snapshots
          FillStream.new(stream, pool,
            row_ids ? columns.size - extra : nil, file.row_id_start,
            snapshots ? columns.size - 1 : nil, file.begin_snapshot)
        end

        # Stands for the columns with row ids, snapshots and positions.
        INTERNAL = ColumnInfo.new(-1_i64, 0_i64, nil, "", "int64")

        private def internal(file : DataFileInfo, id : Int64, name : String) : Source
          info = footer(file)
          index = info.index(id) || (info.field_ids? ? nil : info.schema.index_of?(name))
          index ? Present.new(info.schema[index].name, info.schema[index].data_type) : Constant.new(nil)
        end

        # Describes `file` for a Parquet scan of `sources`.
        def task(file : DataFileInfo, sources : Array(Source), deleted : Array(Int64)? = nil) : Arrow::Dataset::ParquetFileTask
          mapping = {} of String => String
          sources.each_with_index { |source, i| mapping[Segment.plan_name(i)] = source.name if source.is_a?(Present) }
          Arrow::Dataset::ParquetFileTask.new(
            path: @catalog.storage.key(file.path),
            size: file.file_size_bytes,
            row_count: file.record_count,
            deleted_positions: deleted,
            column_mapping: mapping,
          )
        end

        # Returns `#deleted_positions` of those of `files` that have any, reading some at a time.
        def deleted_positions(files : Array(DataFileInfo), set : FileSet, pool : Arrow::MemoryPool) : Hash(Int64, Array(Int64))
          result = {} of Int64 => Array(Int64)
          lock = Sync::Mutex.new
          SQL.concurrently(files.select { |file| deletes?(file, set) }) do |file|
            positions = deleted_positions(file, set, pool)
            lock.synchronize { result[file.data_file_id] = positions }
          end
          result
        end

        # Returns `true` if the scan must leave out rows of `file`.
        private def deletes?(file : DataFileInfo, files : FileSet) : Bool
          files.delete_files.has_key?(file.data_file_id) || files.inlined_deletes.has_key?(file.data_file_id) ||
            (file.partial_max || 0_i64) > @state.snapshot.snapshot_id
        end

        # Returns the sorted positions in `file` that are deleted, or not yet inserted, at the snapshot.
        def deleted_positions(file : DataFileInfo, files : FileSet, pool : Arrow::MemoryPool) : Array(Int64)
          snapshot = @state.snapshot.snapshot_id
          result = [] of Int64
          if delete_file = files.delete_files[file.data_file_id]?
            if simple_deletes?(delete_file, files)
              result = read_positions(delete_file, file.record_count, pool)
            else
              read_deletes(delete_file, file.record_count, pool).each do |position, deleted_at|
                result << position if deleted_at.nil? || deleted_at <= snapshot
              end
            end
          end
          files.inlined_deletes[file.data_file_id]?.try { |positions| result.concat(positions) }
          if (last = file.partial_max) && last > snapshot
            position = 0_i64
            stream = open(file, [] of ColumnInfo, pool, snapshots: true)
            begin
              while batch = stream.next_batch
                ids = batch[0]
                batch.physical_row_count.times { |i| result << position + i if Scalars.get(ids, i).as(Int64) > snapshot }
                position += batch.physical_row_count
                batch.release
              end
            ensure
              stream.close
            end
          end
          result.sort!.uniq!
        end

        # Returns `true` if all positions in a delete file are deleted at the snapshot.
        private def simple_deletes?(delete_file : DeleteFileInfo, files : FileSet) : Bool
          delete_file.format == "parquet" && !files.later_deletes?(delete_file, @catalog)
        end

        # Reads only the positions of a delete file.
        private def read_positions(delete_file : DeleteFileInfo, rows : Int64, pool : Arrow::MemoryPool) : Array(Int64)
          storage = @catalog.storage
          positions = SQL.data_errors do
            Arrow::Dataset::PositionalDeletes.load_single_file_positions(storage.files, [{storage.key(delete_file.path), delete_file.file_size_bytes}], pool: pool)
          end
          raise DuckLakeError.new("DuckLake delete file #{delete_file.path.inspect} has no positions") unless positions
          unless positions.first >= 0 && positions.last < rows
            raise DuckLakeError.new("DuckLake delete file #{delete_file.path.inspect} has positions outside of the data file")
          end
          positions
        rescue ex : Arrow::Dataset::MissingFileError
          raise NotFoundError.new("DuckLake delete file #{delete_file.path.inspect} does not exist", cause: ex)
        end

        # Returns `true` if a delete file has rows that different snapshots deleted, or can have.
        def self.dated?(catalog : Catalog, delete_file : DeleteFileInfo) : Bool
          return Puffin.dated?(catalog.storage.get(delete_file.path)) if delete_file.format == "puffin"
          return false unless delete_file.format == "parquet"
          info = catalog.footers.get(catalog.storage.key(delete_file.path), delete_file.file_size_bytes, nil)
          !(info.index(Footer::SNAPSHOT_ID) || info.schema.index_of?(Footer::SNAPSHOT_ID_NAME)).nil?
        end

        # Reads a delete file: positions in order, with the snapshot that deleted each if known.
        def read_deletes(delete_file : DeleteFileInfo, rows : Int64, pool : Arrow::MemoryPool) : Array({Int64, Int64?})
          storage = @catalog.storage
          # They are never encrypted, even if the catalog has a key for them.
          return Puffin.read(storage.get(delete_file.path), rows) if delete_file.format == "puffin"
          raise Arrow::UnsupportedError.new("DuckLake delete files in format #{delete_file.format.inspect} are not supported") unless delete_file.format == "parquet"
          key = storage.key(delete_file.path)
          info = Footer.read(storage.files, key, delete_file.file_size_bytes)
          position = info.index(Footer::DELETE_POSITION) || info.schema.index_of?("pos") || raise DuckLakeError.new("DuckLake delete file #{delete_file.path.inspect} has no positions")
          snapshot = info.index(Footer::SNAPSHOT_ID) || info.schema.index_of?(Footer::SNAPSHOT_ID_NAME)
          sources = [Present.new(info.schema[position].name, Arrow::DataType.int64)] of Source
          sources << (snapshot ? Present.new(info.schema[snapshot].name, Arrow::DataType.int64) : Constant.new(nil))
          int = Arrow::DataType.int64
          schema = Arrow::Schema.new([Arrow::Field.new("pos", int), Arrow::Field.new("snapshot", int)])
          mapping = {} of String => String
          sources.each_with_index { |source, i| mapping[Segment.plan_name(i)] = source.name if source.is_a?(Present) }
          file = Arrow::Dataset::ParquetFileTask.new(path: key, size: delete_file.file_size_bytes, column_mapping: mapping)
          result = [] of {Int64, Int64?}
          stream = Segment.new(@catalog, schema, [INTERNAL, INTERNAL], sources, [file], cache: false).open_stream(pool, nil, false)
          begin
            while batch = stream.next_batch
              batch.physical_row_count.times do |i|
                value = Scalars.get(batch[0], i).as?(Int64)
                unless value && 0 <= value < rows
                  batch.release
                  raise DuckLakeError.new("DuckLake delete file #{delete_file.path.inspect} has the invalid position #{value.inspect}")
                end
                result << {value, Scalars.get(batch[1], i).as?(Int64)}
              end
              batch.release
            end
          ensure
            stream.close
          end
          result.sort_by!(&.[0])
        end
      end

      # :nodoc:
      #
      # Text of column defaults and hive values, which is DuckDB's text of a value.
      module Defaults
        extend self

        # Converts a value given by the user to one of `column`: dates and timestamps can be `Time`s,
        # text, or integers in the unit of the type, UUIDs `UUID`s or text, times `Time::Span`s or text,
        # lists arrays, and structs and maps hashes. Raises `ArgumentError` if it does not fit.
        def value(value, column : ColumnInfo) : Scalar
          result = case value
                   when Nil, Datums, Arrow::IntervalMonthDayNano
                     value
                   when Array
                     column.type == "list" ? Datums.new(value.map { |item| value(item, column.children[0]).as(Scalar) }) : invalid(value, column.type)
                   when Hash
                     hash_value(value, column)
                   when ::UUID
                     column.type == "uuid" ? value.bytes.to_slice.dup : invalid(value, column.type)
                   when Time::Span
                     span(value, column)
                   when Bytes
                     column.type.in?("blob", "geometry") || (column.type == "uuid" && value.size == 16) ? value : invalid(value, column.type)
                   when String
                     text_value(value, column)
                   when Arrow::Int256
                     column.type.ends_with?("int128") ? value : invalid(value, column.type)
                   else
                     value(value, column.arrow_type)
                   end
          invalid(value, column.type) unless column.fits?(result)
          result
        end

        private def text_value(text : String, column : ColumnInfo) : Scalar
          return text.to_slice if column.type == "blob"
          value = Text.parse?(text, column)
          invalid(text, column.type) if value.nil?
          value
        end

        private def hash_value(value : Hash, column : ColumnInfo) : Scalar
          case column.type
          when "map"
            Datums.new(value.map do |key, item|
              name = value(key, column.children[0])
              invalid(value, "map") if name.nil?
              Datums.of(name, value(item, column.children[1])).as(Scalar)
            end)
          when "struct"
            names = value.keys.map(&.to_s)
            unknown = names.find { |name| column.children.none? { |child| child.name.compare(name, case_insensitive: true) == 0 } }
            raise ArgumentError.new("Column #{column.name.inspect} has no field #{unknown.inspect}") if unknown
            Datums.new(column.children.map do |child|
              found = value.find { |name, _| name.to_s.compare(child.name, case_insensitive: true) == 0 }
              found ? value(found[1], child).as(Scalar) : child.literal_default.as(Scalar)
            end)
          else invalid(value, column.type)
          end
        end

        private def span(value : Time::Span, column : ColumnInfo) : Scalar
          case column.type
          when "time", "timetz" then value.total_nanoseconds.to_i64 // 1000 if Time::Span.zero <= value <= 24.hours
          when "time_ns"        then value.total_nanoseconds.to_i64 if Time::Span.zero <= value <= 24.hours
          when "interval"       then Arrow::IntervalMonthDayNano.new(0, value.days, (value - value.days.days).total_nanoseconds.to_i64)
          end || invalid(value, column.type)
        end

        private def invalid(value, type) : NoReturn
          raise ArgumentError.new("#{value.inspect} is not a value of type #{type}")
        end

        # Converts a value given by the user to one of `type`: dates and timestamps can be `Time`s,
        # text, or integers in the unit of the type. Raises `ArgumentError` if it does not fit.
        def value(value, type : Arrow::DataType) : Scalar
          temporal = type.kind.date32? || type.kind.timestamp?
          result = case value
                   when Nil    then return
                   when String then type.kind.binary_view? ? value.to_slice : Text.parse?(value, type)
                   when Bytes  then type.kind.binary_view? ? value : nil
                   when Time
                     nanos = value.to_unix.to_i128 * 1_000_000_000 + value.nanosecond
                     if type.kind.date32?
                       (value.to_unix // 86_400).to_i32
                     elsif type.kind.timestamp?
                       (nanos // (1_000_000_000 // Text.ticks(type))).to_i64
                     end
                   when Int
                     if temporal
                       type.kind.date32? ? value.to_i32 : value.to_i64
                     else
                       Text.parse?(value.to_s, type)
                     end
                   else type.kind.utf8_view? ? nil : Text.parse?(value.to_s, type)
                   end
          result.nil? ? raise ArgumentError.new("#{value.inspect} is not a value of type #{type}") : result
        rescue OverflowError
          raise ArgumentError.new("#{value.inspect} is out of range for type #{type}")
        end

        def format(value : Scalar, column : ColumnInfo) : String?
          Text.format(value, column) unless value.nil?
        end
      end

      # :nodoc:
      #
      # Files with the same physical columns, read with one Parquet scan and converted to `schema`.
      class Segment
        getter files : Array(Arrow::Dataset::ParquetFileTask)

        def initialize(@catalog : Catalog, @schema : Arrow::Schema, @columns : Array(ColumnInfo), @sources : Array(FileReader::Source), @files,
                       @predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate, @limit : Int64? = nil, @cache : Bool = true,
                       @metrics : Arrow::Stats::ReadMetrics? = nil, @bloom_cache : Arrow::Stats::BloomFilterCache? = nil)
        end

        # Name of output column `index` in the Parquet scan, which no real column has.
        def self.plan_name(index : Int32) : String
          "\u0000#{index}"
        end

        def open_stream(pool : Arrow::MemoryPool, cancellation : Arrow::CancellationToken?, parallel : Bool) : Arrow::BatchStream
          fields = [] of Arrow::Field
          indices = [] of Int32?
          sources = @sources.map_with_index do |source, i|
            indices << nil
            next source unless source.is_a?(FileReader::Present)
            indices[-1] = fields.size
            type, source = Segment.scan_source(source, @columns[i])
            fields << Arrow::Field.new(Segment.plan_name(i), type, nullable: true)
            source
          end
          # The scan needs a column to count rows with; one that no file has costs nothing.
          fields << Arrow::Field.new("\u0000none", Arrow::DataType.boolean, nullable: true) if fields.empty?
          plan = Arrow::Dataset::ParquetScanPlan.new(
            store: @catalog.storage.files,
            full_schema: Arrow::Schema.new(fields),
            files: @files,
            predicates: scan_predicates,
            limit: @limit,
            meta_cache: @cache ? @catalog.parquet_meta_cache : nil,
            bloom_cache: @bloom_cache,
            metrics: @metrics,
            delete_mode: Arrow::Dataset::DeleteMode::Materialize,
            preserve_order: true,
            label: "DuckLakeScan",
            mapping: Arrow::Dataset::SchemaMapping.by_name(variant_reader: VARIANT_READER),
          )
          stream = SQL.data_errors { plan.open_stream(pool: pool, cancellation: cancellation, parallel: parallel, metrics: @metrics, bloom_cache: @bloom_cache) }
          SegmentStream.new(stream, @schema, @columns, sources, indices, pool)
        end

        private VARIANT_READER = Arrow::Dataset::SchemaMapping::VariantReader.new do |array, type, pool|
          Reshape.unshredded(array, type, pool)
        end

        # Returns the type in which the Parquet scan reads `source`, with only the fields that
        # `column` needs, and the source of the column in that type.
        def self.scan_source(source : FileReader::Present, column : ColumnInfo) : {Arrow::DataType, FileReader::Present}
          return {ColumnTypes::VARIANT, source.copy_with(type: ColumnTypes::VARIANT)} if column.type == "variant"
          return {scan_type(source.type, column.arrow_type), source} unless column.nested?
          fields = [] of Arrow::Field
          parts = source.parts.map_with_index do |part, i|
            next part unless part.is_a?(FileReader::Present)
            type, inner = scan_source(part, column.children[i])
            name = source.type.struct? ? source.type.child_field(part.index).name : part.name
            fields << Arrow::Field.new(name, type, nullable: !(source.type.map? && i == 0))
            inner.at(source.type.struct? ? fields.size - 1 : i).as(FileReader::Source)
          end
          type = case column.type
                 when "list" then Arrow::DataType.list(fields[0])
                 when "map"  then Arrow::DataType.map(fields[0], fields[1])
                 else
                   # a struct that has none of the fields still tells which rows are null
                   fields << Arrow::Field.new("\u0000none", Arrow::DataType.boolean) if fields.empty?
                   Arrow::DataType.struct_type(fields)
                 end
          {type, source.copy_with(type: type, parts: parts)}
        end

        # Type in which the Parquet scan returns a column of `from` for one of type `to`.
        def self.scan_type(from : Arrow::DataType, to : Arrow::DataType) : Arrow::DataType
          widened = (from.integer? && to.integer?) || (from.float? && to.float?)
          widened && Arrow::Dataset::SchemaEvolution.can_widen?(from, to) ? to : from
        end

        # Predicates on columns that the files have in the type of the table, under scan names.
        private def scan_predicates : Array(Arrow::Predicate)
          @predicates.compact_map { |predicate| rename(predicate) }
        end

        private def rename(predicate : Arrow::Predicate) : Arrow::Predicate?
          column = predicate.column
          unless column.empty?
            index = @schema.index_of?(column) || return
            source = @sources[index]
            return unless source.is_a?(FileReader::Present) && source.type == @schema[index].data_type
            column = Segment.plan_name(index)
          end
          left = predicate.left.try { |inner| rename(inner) || return }
          right = predicate.right.try { |inner| rename(inner) || return }
          Arrow::Predicate.new(predicate.kind, column: column, op: predicate.op, value: predicate.value, values: predicate.values, negated: predicate.negated?, left: left, right: right)
        end
      end

      # :nodoc:
      #
      # Converts the batches of a Parquet scan to the columns of a table.
      class SegmentStream
        include Arrow::BatchStream

        getter schema : Arrow::Schema

        def initialize(@inner : Arrow::BatchStream, @schema, @columns : Array(ColumnInfo), @sources : Array(FileReader::Source), @indices : Array(Int32?), @pool : Arrow::MemoryPool)
        end

        def next_batch : Arrow::RecordBatch?
          batch = SQL.data_errors { @inner.next_batch }
          return unless batch
          begin
            rows = batch.physical_row_count
            columns = [] of Arrow::ColumnArray
            selection = batch.selection.try(&.retain)
            begin
              @sources.each_with_index do |source, i|
                if source.is_a?(FileReader::Present)
                  columns << SQL.data_errors { Reshape.array(batch[@indices[i].not_nil!], source, @columns[i], @pool) }
                else
                  columns << SQL.constant(source.value, @schema[i].data_type, rows, @pool)
                end
              end
              Arrow::RecordBatch.new(@schema, columns, rows, selection)
            rescue ex
              columns.each(&.release)
              selection.try(&.release)
              raise ex
            end
          ensure
            batch.release
          end
        end

        def close : Nil
          @inner.close
        end
      end

      # :nodoc:
      #
      # Replaces missing row ids by consecutive ones, and missing snapshots by that of the file.
      class FillStream
        include Arrow::BatchStream

        @position = 0_i64

        def initialize(@inner : Arrow::BatchStream, @pool : Arrow::MemoryPool, @row_ids : Int32?, @first_row_id : Int64?, @snapshots : Int32?, @snapshot : Int64)
        end

        def schema : Arrow::Schema
          @inner.schema
        end

        def next_batch : Arrow::RecordBatch?
          batch = @inner.next_batch
          return unless batch
          columns = batch.columns.map(&.retain.as(Arrow::ColumnArray))
          begin
            if index = @row_ids
              first = @first_row_id
              fill(columns, index) { |i| first ? first + @position + i : raise DuckLakeError.new("Corrupt DuckLake catalog: a data file has no row ids") }
            end
            if index = @snapshots
              fill(columns, index) { @snapshot }
            end
            @position += batch.physical_row_count
            Arrow::RecordBatch.new(schema, columns, batch.physical_row_count)
          rescue ex
            columns.each(&.release)
            raise ex
          ensure
            batch.release
          end
        end

        private def fill(columns : Array(Arrow::ColumnArray), index : Int32, & : Int32 -> Int64) : Nil
          column = columns[index]
          return if column.null_count == 0
          builder = Arrow::PrimitiveArrayBuilder(Int64).new(column.length, @pool)
          begin
            column.length.times { |i| builder.append(Scalars.get(column, i).as?(Int64) || yield i) }
            columns[index] = builder.finish
          rescue ex
            builder.release
            raise ex
          end
          column.release
        end

        def close : Nil
          @inner.close
        end
      end

      # :nodoc:
      #
      # Turns the errors that missing and corrupt files cause into `Arrow::Error`s.
      def self.data_errors(& : -> T) : T forall T
        yield
      rescue ex : ::ObjectStore::NotFoundError
        raise NotFoundError.new("DuckLake data file is missing: #{ex.message}", cause: ex)
      rescue ex : IO::EOFError | IndexError | OverflowError | ArgumentError
        raise DuckLakeError.new("Invalid DuckLake data file: #{ex.message}", cause: ex)
      rescue ex : ::ObjectStore::Error | IO::Error
        raise StorageError.new("DuckLake cannot read a data file: #{ex.message}", cause: ex)
      end

      # :nodoc:
      #
      # Returns an array of `rows` times `value`.
      def self.constant(value : Scalar, type : Arrow::DataType, rows : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        builder = ScalarBuilder.new(type, rows, pool)
        begin
          rows.times { builder.append(value) }
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end
    end
  end
end
