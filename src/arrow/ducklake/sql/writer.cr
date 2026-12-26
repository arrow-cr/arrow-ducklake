module Arrow
  module DuckLake
    module SQL
      # A data file that was written but is not part of the lake yet.
      class NewFile
        # Full path.
        getter path : String
        getter record_count : Int64
        getter size : Int64
        getter footer_size : Int64
        getter row_groups : Int32
        getter stats : Array(FileStats)
        getter partition : {Int64, Array(String?)}?
        # Whether the rows carry the row ids they had before.
        getter? keeps_row_ids : Bool
        getter encryption_key : EncryptionKey?
        # Name mapping of a file that was not written for the lake.
        property mapping : Array(FileReader::MappedColumn)?

        def initialize(@path, @record_count, @size, @footer_size, @row_groups, @stats, @partition = nil, @keeps_row_ids = false, @encryption_key = nil)
        end

        # :nodoc:
        def with_partition(partition : {Int64, Array(String?)}?) : NewFile
          copy(@stats, partition)
        end

        # :nodoc:
        #
        # Returns this file, written for the columns `from`, as one of a table with the columns `to`.
        def redefined(from : Array(ColumnInfo), to : Array(ColumnInfo)) : NewFile
          stats = Stats.retype(@stats, from, to)
          old = from.flat_map(&.tree).map(&.column_id).to_set
          kept = to.flat_map(&.tree).map(&.column_id).to_set
          stats.select! { |entry| kept.includes?(entry.column_id) }
          Stats.added(old, to, nil) { |column, top| stats.concat(Stats.constant(column, top, @record_count)) }
          copy(stats, @partition)
        end

        private def copy(stats : Array(FileStats), partition : {Int64, Array(String?)}?) : NewFile
          NewFile.new(@path, @record_count, @size, @footer_size, @row_groups, stats, partition, @keeps_row_ids, @encryption_key).tap(&.mapping=(@mapping))
        end
      end

      # :nodoc:
      #
      # Rows to write: batches with the columns of a table, and optionally the row ids and
      # snapshots the rows had before.
      class RowSet
        getter batches : Array(Arrow::RecordBatch)
        getter row_ids : Array(Array(Int64))?
        getter snapshots : Array(Array(Int64))?

        def initialize(@batches, @row_ids = nil, @snapshots = nil)
        end

        def rows : Int64
          @batches.sum(0_i64, &.row_count.to_i64)
        end

        def release : Nil
          @batches.each(&.release)
          @batches.clear
        end
      end

      # :nodoc:
      #
      # Writes Parquet data files, with field ids, statistics and partition directories.
      class FileWriter
        # Most vectors in a deletion vector file. A Parquet file is smaller for more snapshots,
        # since it does not repeat the positions for each.
        private MAX_VECTORS = 64

        # Time of `now()` in defaults.
        @now = Time.utc

        # Paths of all files written so far, for cleaning up after a failure.
        getter written = [] of String

        def initialize(@storage : Storage, @state : TableState, @settings : Settings, @pool : Arrow::MemoryPool,
                       @options : Arrow::Parquet::WriterOptions? = nil)
        end

        # Returns `batches` with exactly the columns of the table: by name, in any order, with missing
        # columns filled with their default. Values may be widened but not changed.
        def conform(batches : Array(Arrow::RecordBatch)) : Array(Arrow::RecordBatch)
          schema = @state.schema
          result = [] of Arrow::RecordBatch
          begin
            batches.each { |batch| result << conform(batch, schema) }
            result
          rescue ex
            result.each(&.release)
            raise ex
          end
        end

        private def conform(batch : Arrow::RecordBatch, schema : Arrow::Schema) : Arrow::RecordBatch
          raise Arrow::UnsupportedError.new("Batches with changelog operations cannot be written to DuckLake tables") if batch.changelog?
          if batch.schema == schema && !batch.filtered? && batch.columns.none?(Arrow::ConstantArray)
            @state.columns.each_with_index { |column, i| check(batch[i], column) }
            return batch.retain
          end
          used = Set(Int32).new
          indices = @state.columns.map do |column|
            index = batch.schema.index_of?(column.name) || batch.schema.fields.index { |field| field.name.compare(column.name, case_insensitive: true) == 0 }
            used << index if index
            index
          end
          batch.schema.fields.each_with_index do |field, i|
            raise Arrow::SchemaError.new("Column #{field.name.inspect} does not exist in DuckLake table #{@state.info.name.inspect}") unless used.includes?(i)
          end
          dense = batch.filtered? ? Arrow::Kernels.compact(batch, @pool) : batch.retain
          columns = [] of Arrow::ColumnArray
          begin
            schema.fields.each_with_index do |field, i|
              if index = indices[i]
                columns << convert(dense[index], @state.columns[i], field)
              else
                columns << default(@state.columns[i], field, dense.physical_row_count)
              end
            end
            Arrow::RecordBatch.new(schema, columns, dense.physical_row_count)
          rescue ex
            columns.each(&.release)
            raise ex
          ensure
            dense.release
          end
        end

        private def default(column : ColumnInfo, field : Arrow::Field, rows : Int32) : Arrow::ColumnArray
          expression = column.default_expression
          value = expression ? nil : column.literal_default
          result = if expression.try(&.volatile?)
                     expression = expression.not_nil!
                     ScalarBuilder.build(field.data_type, Array(Scalar).new(rows) { expression.evaluate(column, @now) }, @pool)
                   else
                     SQL.constant(expression ? expression.evaluate(column, @now) : value, field.data_type, rows, @pool)
                   end
          begin
            check(result, column)
          rescue ex
            result.release
            raise ex
          end
          result
        end

        # Returns `array` as values of `column`, if that loses nothing.
        def convert(array : Arrow::ColumnArray, column : ColumnInfo, field : Arrow::Field = column.arrow_field) : Arrow::ColumnArray
          from, to = array.data_type, field.data_type
          if array.is_a?(Arrow::ConstantArray)
            array = Arrow::Kernels.materialize_constant(array, @pool)
          else
            array = array.retain
          end
          begin
            unless Convert.widening?(from, to)
              raise Arrow::SchemaError.new("Column #{field.name.inspect} has type #{from}, the DuckLake table has #{to}")
            end
            result = Reshape.array(array, Reshape.by_name(field.name, from, column), column, @pool)
            begin
              check(result, column)
            rescue ex
              result.release
              raise ex
            end
            result
          ensure
            array.release
          end
        end

        # Checks values that fit the Arrow type but not the column, or a Parquet file.
        private def check(array : Arrow::ColumnArray, column : ColumnInfo) : Nil
          return unless column.leaves.any? { |leaf| CHECKED.includes?(leaf.type) }
          Leaves.each(column, array) do |leaf, values, rows, _|
            next unless CHECKED.includes?(leaf.type)
            limit = Text.ticks(values.data_type) * 86_400 if values.data_type.time?
            each_value(values, rows) do |value|
              valid = case value
                      when Arrow::Int256               then leaf.fits?(value)
                      when Int64                       then limit.nil? || 0 <= value <= limit
                      when Arrow::IntervalMonthDayNano then value.months >= 0 && value.days >= 0 && value.nanoseconds >= 0 && value.nanoseconds % 1_000_000 == 0
                      when Datums                      then VariantBytes.split?(VariantBytes.join(value)) == value
                      else                                  true
                      end
              next if valid
              hint = leaf.type == "interval" ? "; Parquet only has intervals of whole milliseconds that are not negative" : ""
              raise Arrow::Error.new("#{value} is not a value of type #{leaf.type} for column #{column.name.inspect}#{hint}")
            end
          end
        end

        private CHECKED = {"int128", "uint128", "time", "time_ns", "timetz", "interval", "variant"}

        private def each_value(array : Arrow::ColumnArray, rows : Array(Int32)?, & : Scalar ->) : Nil
          if rows
            rows.each { |row| yield Scalars.get(array, row) }
          else
            array.length.times { |row| yield Scalars.get(array, row) }
          end
        end

        # Writes `rows` to one or more files.
        def write(rows : RowSet) : Array(NewFile)
          return [] of NewFile if rows.rows == 0
          return write_ordered(rows) if @state.sort_keys.empty? || !@settings.sort_on_insert?
          sorted = Sorter.sort(rows, @state, @pool)
          begin
            write_ordered(sorted)
          ensure
            sorted.release unless sorted.same?(rows)
          end
        end

        # Writes `rows` as they are ordered.
        def write_ordered(rows : RowSet) : Array(NewFile)
          return split(rows).map { |part| write_file(part, nil, @state.info.path) } unless spec = @state.partition
          files = [] of NewFile
          each_partition(rows, spec) do |values, part|
            partition = {spec.partition_id, values}
            directory = directory(partition)
            split(part).each { |piece| files << write_file(piece, partition, directory) }
          end
          files
        end

        # Writes rows that belong to one partition, or to none, sorted if the table is.
        def write_group(rows : RowSet, partition : {Int64, Array(String?)}?, directory : String) : Array(NewFile)
          return [] of NewFile if rows.rows == 0
          sorted = @state.sort_keys.empty? ? rows : Sorter.sort(rows, @state, @pool)
          begin
            split(sorted, MAX_FILE_SIZE).map { |part| write_file(part, partition, directory) }
          ensure
            sorted.release unless sorted.same?(rows)
          end
        end

        # Yields the partition values of `rows` and the rows that have them, which are released afterwards.
        private def each_partition(rows : RowSet, spec : PartitionSpec, & : Array(String?), RowSet ->) : Nil
          columns = @state.partition_columns
          names = columns.map(&.name)
          order = [] of Array(String?)
          selected = {} of Array(String?) => Array(Array(UInt32))
          rows.batches.each_with_index do |batch, b|
            arrays = names.map { |name| batch[name] }
            cache = Array(Hash(Scalar, String?)).new(arrays.size) { {} of Scalar => String? }
            batch.physical_row_count.times do |row|
              values = Array(String?).new(arrays.size) do |i|
                value = Scalars.get(arrays[i], row)
                next Transform.text(spec.fields[i].transform, value, columns[i]) if value.is_a?(Float32 | Float64)
                cache[i].fetch(value) { cache[i][value] = Transform.text(spec.fields[i].transform, value, columns[i]) }
              end
              lists = selected[values]?
              unless lists
                order << values
                lists = selected[values] = Array(Array(UInt32)).new(rows.batches.size) { [] of UInt32 }
              end
              lists[b] << row.to_u32
            end
          end
          order.each do |values|
            part = take(rows, selected[values])
            begin
              yield values, part
            ensure
              part.release
            end
          end
        end

        private def take(rows : RowSet, selected : Array(Array(UInt32))) : RowSet
          batches = [] of Arrow::RecordBatch
          ids = rows.row_ids ? [] of Array(Int64) : nil
          snapshots = rows.snapshots ? [] of Array(Int64) : nil
          selected.each_with_index do |indices, b|
            next if indices.empty?
            batches << SQL.take(rows.batches[b], indices, @pool)
            ids.try { |list| list << indices.map { |i| rows.row_ids.not_nil![b][i] } }
            snapshots.try { |list| list << indices.map { |i| rows.snapshots.not_nil![b][i] } }
          end
          RowSet.new(batches, ids, snapshots)
        rescue ex
          batches.try(&.each(&.release))
          raise ex
        end

        # Divides rows so that no file has much more than `limit` bytes, before they are compressed.
        private def split(rows : RowSet, limit : Int64 = @settings.target_file_size) : Array(RowSet)
          return [rows] if rows.batches.size < 2
          parts = [] of RowSet
          start = 0
          size = 0_i64
          rows.batches.each_with_index do |batch, i|
            bytes = SQL.byte_size(batch)
            if i > start && size + bytes > limit
              parts << slice(rows, start, i)
              start = i
              size = 0_i64
            end
            size += bytes
          end
          parts << slice(rows, start, rows.batches.size)
        end

        private def slice(rows : RowSet, from : Int32, to : Int32) : RowSet
          RowSet.new(rows.batches[from...to], rows.row_ids.try(&.[from...to]), rows.snapshots.try(&.[from...to]))
        end

        private def write_file(rows : RowSet, partition : {Int64, Array(String?)}?, directory : String) : NewFile
          draft = draft(rows.batches, wide_integers(rows), !rows.row_ids.nil?, !rows.snapshots.nil?)
          begin
            rows.batches.each_with_index { |batch, i| draft.add(batch, rows.row_ids.try(&.[i]), rows.snapshots.try(&.[i])) }
            save(draft, partition, directory)
          ensure
            draft.abort
          end
        end

        # Starts a file with rows such as those of `sample`.
        protected def draft(sample : Array(Arrow::RecordBatch), wide : Set(Int64), row_ids : Bool, snapshots : Bool) : Draft
          fields = @state.columns.map { |column| physical_field(column, wide) }
          fields << Footer.with_field_id(Arrow::Field.new(unused_name(fields, Footer::ROW_ID_NAME), Arrow::DataType.int64), Footer::ROW_ID) if row_ids
          fields << Footer.with_field_id(Arrow::Field.new(unused_name(fields, Footer::SNAPSHOT_ID_NAME), Arrow::DataType.int64), Footer::SNAPSHOT_ID) if snapshots
          options = @options || @settings.writer_options(sample)
          options = duckdb_encrypted_options(options) if @storage.encrypts?
          Draft.new(@state.columns, Arrow::Schema.new(fields), options, @settings.skip_stats_columns, row_ids, @pool)
        end

        # DuckDB 2.0 rejects encrypted Bloom filters and encrypted dictionary chunks with multiple
        # data pages. Strip Bloom filters and keep one data page per row group for dictionary columns.
        private def duckdb_encrypted_options(options : Arrow::Parquet::WriterOptions) : Arrow::Parquet::WriterOptions
          return options if options.bloom_filter_columns.empty? && !options.use_dictionary? && !options.write_page_index?
          Arrow::Parquet::WriterOptions.new(
            compression: options.compression,
            row_group_size: options.row_group_size,
            use_dictionary: options.use_dictionary?,
            data_page_version: options.data_page_version,
            bloom_filter_columns: [] of String,
            bloom_filter_fpp: options.bloom_filter_fpp,
            column_encodings: options.column_encodings,
            key_value_metadata: options.key_value_metadata,
            field_ids: options.field_ids,
            sorting_columns: options.sorting_columns,
            page_size: options.use_dictionary? ? Int32::MAX : options.page_size,
            page_rows: options.use_dictionary? ? Int32::MAX : options.page_rows,
            write_page_index: false,
            write_page_checksums: options.write_page_checksums?,
            store_arrow_schema: options.store_arrow_schema?,
            compression_level: options.compression_level,
            encryption: options.encryption,
          )
        end

        # Finishes `draft` and puts it into the object store.
        protected def save(draft : Draft, partition : {Int64, Array(String?)}?, directory : String) : NewFile
          bytes, stats = draft.finish
          info = Footer.read(bytes)
          stats = Stats.with_sizes(stats, @state.columns, info.metadata)
          footer_size = info.footer_size
          unbounded = [] of Int32
          Stats.each_leaf(@state.columns) do |leaf, index|
            unbounded << index if leaf.type.starts_with?("float") && stats.find(&.column_id.== leaf.column_id).try(&.contains_nan) != false
          end
          unless unbounded.empty?
            size = bytes.size
            bytes = Footer.without_bounds(bytes, unbounded)
            footer_size += bytes.size - size
          end
          path = "#{directory}#{SQL.file_name}.parquet"
          @written << path
          size, footer_size, key = @storage.put_parquet(path, bytes, footer_size)
          NewFile.new(path, draft.rows, size, footer_size, info.metadata.row_groups.size, stats, partition, draft.row_ids?, key)
        end

        # Files stay smaller than what fits into one block of memory.
        private MAX_FILE_SIZE = 1_i64 << 30

        # Most bytes of files to join into one.
        def group_size : Int64
          Math.min(@settings.target_file_size, MAX_FILE_SIZE * 2 // 3)
        end

        # Whether rows can go into a file as they come. Sorting needs all of them, and so does the type
        # that 128-bit integers get in the file.
        def streams? : Bool
          @state.sort_keys.empty? && @state.columns.none?(&.leaves.any?(&.type.ends_with?("int128")))
        end

        # Yields a `Stream` for the rows of new files. Only a row group is in memory, and what is compressed.
        # Returns the files with the first and last snapshot of each. There can be more than one if they
        # get too large, or none if there are no rows.
        def write_stream(partition : {Int64, Array(String?)}?, directory : String, & : Stream ->) : Array({NewFile, Int64, Int64})
          stream = Stream.new(self, partition, directory)
          begin
            yield stream
            stream.finish
          ensure
            stream.abort
          end
        end

        # Rows on their way to one file, or to several large ones.
        class Stream
          @draft : Draft?
          @first = Int64::MAX
          @last = 0_i64
          @files = [] of {NewFile, Int64, Int64}

          def initialize(@writer : FileWriter, @partition : {Int64, Array(String?)}?, @directory : String)
          end

          # Adds a batch, which still belongs to the caller, with the row ids and snapshots the rows had.
          def add(batch : Arrow::RecordBatch, row_ids : Array(Int64), snapshots : Array(Int64)?) : Nil
            draft = @draft ||= @writer.draft([batch], Set(Int64).new, true, !snapshots.nil?)
            draft.add(batch, row_ids, snapshots)
            snapshots.try &.each { |id| @first, @last = Math.min(@first, id), Math.max(@last, id) }
            finish if draft.size >= MAX_FILE_SIZE
          end

          def finish : Array({NewFile, Int64, Int64})
            @draft.try { |draft| @files << {@writer.save(draft, @partition, @directory), @first == Int64::MAX ? 0_i64 : @first, @last} }
            @draft = nil
            @first, @last = Int64::MAX, 0_i64
            @files
          end

          # Frees the memory of an unfinished file.
          def abort : Nil
            @draft.try(&.abort)
          end
        end

        # A data file whose rows come a batch at a time.
        class Draft
          getter rows = 0_i64
          getter? row_ids : Bool

          def initialize(columns : Array(ColumnInfo), @schema : Arrow::Schema, options : Arrow::Parquet::WriterOptions, skip : Set(Int64), @row_ids, @pool : Arrow::MemoryPool)
            @plain = columns.size
            @io = IO::Memory.new
            @stats = Stats::Collector.new(columns, skip)
            @writer = Arrow::Parquet::Writer.new(@io, @schema, @pool, options)
          end

          # Bytes so far.
          def size : Int64
            @io.size.to_i64
          end

          def add(batch : Arrow::RecordBatch, row_ids : Array(Int64)?, snapshots : Array(Int64)?) : Nil
            @stats.add(batch)
            physical = physical(batch, {row_ids, snapshots})
            begin
              @writer.write(physical)
            ensure
              physical.release
            end
            @rows += batch.physical_row_count
          end

          private def physical(batch : Arrow::RecordBatch, extra : {Array(Int64)?, Array(Int64)?}) : Arrow::RecordBatch
            columns = [] of Arrow::ColumnArray
            begin
              batch.columns.first(@plain).each_with_index { |column, i| columns << Reshape.to_type(column, @schema[i].data_type, @pool) }
              extra.each { |values| columns << Arrow::Int64Array.from_values(values, pool: @pool) if values }
              Arrow::RecordBatch.new(@schema, columns, batch.physical_row_count)
            rescue ex
              columns.each(&.release)
              raise ex
            end
          end

          def finish : {Bytes, Array(FileStats)}
            @writer.close
            {@io.to_slice, @stats.finish}
          end

          # Frees the memory of an unfinished file.
          def abort : Nil
            @writer.abort
          end
        end

        # Returns where files with rows of the one at `path` belong: next to it, or in the directory
        # of the table if it was made elsewhere.
        def directory(path : String) : String
          path.starts_with?(@state.info.path) ? path[0..path.rindex!('/')] : @state.info.path
        end

        # Returns where the files of a partition belong.
        private def directory(partition : {Int64, Array(String?)}?) : String
          return @state.info.path unless partition && @settings.hive_file_pattern?(!@storage.encrypts?)
          keys = Transform.key_names(@state.partition.not_nil!.fields, @state.partition_columns.map(&.name))
          "#{@state.info.path}#{Transform.directory(keys, partition[1])}"
        end

        # Returns the 128-bit integer columns with a number of more than 38 digits.
        private def wide_integers(rows : RowSet) : Set(Int64)
          wide = Set(Int64).new
          limit = Arrow::Int256.pow10(38)
          @state.columns.each_with_index do |column, i|
            next unless column.leaves.any?(&.type.ends_with?("int128"))
            rows.batches.each do |batch|
              Leaves.each(column, batch[i]) do |leaf, array, selected, _|
                next unless leaf.type.ends_with?("int128") && !wide.includes?(leaf.column_id)
                each_value(array, selected) { |value| wide << leaf.column_id if value.is_a?(Arrow::Int256) && !(-limit < value < limit) }
              end
            end
          end
          wide
        end

        # Describes `column` in a file, with field ids. DuckDB declares every column optional, so
        # that a table can drop NOT NULL constraints.
        #
        # Parquet has no seconds, and no 128-bit integers, which DuckDB writes as doubles. As
        # decimals they stay exact; those with 39 digits only fit text, which DuckDB converts too.
        private def physical_field(column : ColumnInfo, wide : Set(Int64), nullable : Bool = true) : Arrow::Field
          type = case column.type
                 when "struct"      then Arrow::DataType.struct_type(column.children.map { |child| physical_field(child, wide) })
                 when "list"        then Arrow::DataType.list(physical_field(column.children[0], wide))
                 when "map"         then Arrow::DataType.map(physical_field(column.children[0], wide, false), physical_field(column.children[1], wide))
                 when "timestamp_s" then Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond)
                 when "int128", "uint128"
                   wide.includes?(column.column_id) ? Arrow::DataType.utf8_view : Arrow::DataType.decimal128(38, 0)
                 else column.arrow_type
                 end
          Footer.with_field_id(Arrow::Field.new(column.name, type, nullable: nullable, metadata: ColumnTypes.metadata(column.type)), column.column_id)
        end

        private def unused_name(fields : Array(Arrow::Field), name : String) : String
          candidate = name
          counter = 1
          while fields.any? { |field| field.name.compare(candidate, case_insensitive: true) == 0 }
            candidate = "#{name}_#{counter}"
            counter += 1
          end
          candidate
        end

        # Deletes everything this writer wrote.
        def discard : Nil
          @written.each do |path|
            @storage.delete(path)
          rescue DuckLakeError
            # An orphan is harmless, and `delete_orphaned_files` finds it.
          end
          @written.clear
        end

        # Deletes a file that this writer wrote but does not need any more.
        def discard(path : String) : Nil
          @written.delete(path)
          @storage.delete(path)
        rescue DuckLakeError
          # An orphan is harmless.
        end

        # Writes the sorted `positions` as the delete file of `data_file`, and returns its details.
        # With `snapshots`, readers can tell when each row was deleted.
        # Without, they were all deleted by the snapshot that adds the file.
        def write_deletes(data_file : DataFileInfo, positions : Array(Int64), snapshots : Array(Int64)? = nil) : NewDeletes
          first, last = snapshots ? snapshots.minmax : {nil, nil}
          snapshots = nil if first == last
          directory = directory(data_file.path)
          if @settings.write_deletion_vectors? && !@storage.encrypts? && (snapshots.nil? || snapshots.to_set.size <= MAX_VECTORS)
            format, footer, groups = "puffin", nil, nil
            bytes = snapshots ? Puffin.write(positions, snapshots, data_file.path) : Puffin.write(positions)
          else
            format, bytes = "parquet", deletes(data_file, positions, snapshots)
            info = Footer.read(bytes)
            footer, groups = info.footer_size, info.metadata.row_groups.size
          end
          path = "#{directory}#{SQL.file_name}-delete.#{format}"
          @written << path
          if footer
            size, footer, key = @storage.put_parquet(path, bytes, footer)
          else
            @storage.put(path, bytes)
            size = bytes.size.to_i64
          end
          NewDeletes.new(data_file.data_file_id, path, format, positions.size.to_i64, size, footer, groups, first, last, key)
        end

        private def deletes(data_file : DataFileInfo, positions : Array(Int64), snapshots : Array(Int64)?) : Bytes
          fields = [
            Footer.with_field_id(Arrow::Field.new("file_path", Arrow::DataType.utf8_view, nullable: false), Footer::DELETE_PATH),
            Footer.with_field_id(Arrow::Field.new("pos", Arrow::DataType.int64, nullable: false), Footer::DELETE_POSITION),
          ]
          columns = [SQL.constant(data_file.path, Arrow::DataType.utf8_view, positions.size, @pool), Arrow::Int64Array.from_values(positions, pool: @pool)] of Arrow::ColumnArray
          if snapshots
            fields << Footer.with_field_id(Arrow::Field.new(Footer::SNAPSHOT_ID_NAME, Arrow::DataType.int64), Footer::SNAPSHOT_ID)
            columns << Arrow::Int64Array.from_values(snapshots, pool: @pool)
          end
          schema = Arrow::Schema.new(fields)
          batch = Arrow::RecordBatch.new(schema, columns)
          io = IO::Memory.new
          begin
            Arrow::Parquet::Writer.write_batches([batch], schema, io, pool: @pool)
          ensure
            batch.release
          end
          io.to_slice
        end
      end

      # A delete file that was written but is not part of the lake yet.
      record NewDeletes, data_file_id : Int64, path : String, format : String, count : Int64, size : Int64, footer_size : Int64?, row_groups : Int32?,
        # snapshots of the first and the last delete, or `nil` for the one that adds the file
        first_snapshot : Int64?, last_snapshot : Int64?, encryption_key : EncryptionKey? = nil

      # :nodoc:
      #
      # Settings of a table, from the options in the catalog.
      class Settings
        def initialize(@values : Hash(String, String), @skipped : Set(Int64) = Set(Int64).new, @inline_override : Int64? = nil)
        end

        def [](name : String) : String?
          @values[name]?
        end

        # Most rows that a commit keeps in the catalog database instead of a file.
        def inline_limit : Int64
          @inline_override || number("data_inlining_row_limit") || 10_i64
        end

        def target_file_size : Int64
          number("target_file_size") || 536_870_912_i64
        end

        def hive_file_pattern?(default : Bool) : Bool
          flag("hive_file_pattern", default)
        end

        def write_deletion_vectors? : Bool
          flag("write_deletion_vectors", false)
        end

        def sort_on_insert? : Bool
          flag("sort_on_insert", true)
        end

        def rewrite_delete_threshold : Float64
          @values["rewrite_delete_threshold"]?.try(&.to_f64?) || 0.95
        end

        # Identifiers of the columns that get no statistics.
        def skip_stats_columns : Set(Int64)
          @skipped
        end

        # Options for a file with `batches`.
        def writer_options(batches : Array(Arrow::RecordBatch) = [] of Arrow::RecordBatch) : Arrow::Parquet::WriterOptions
          name = @values["parquet_compression"]?.try(&.downcase)
          compression = case name
                        when "uncompressed" then Arrow::Parquet::Compression::Uncompressed
                        when "gzip"         then Arrow::Parquet::Compression::Gzip
                        when "brotli"       then Arrow::Parquet::Compression::Brotli
                        when "lz4"          then Arrow::Parquet::Compression::Lz4
                        when "lz4_raw"      then Arrow::Parquet::Compression::Lz4Raw
                        when "snappy"       then Arrow::Parquet::Compression::Snappy
                        when "zstd"         then Arrow::Parquet::Compression::Zstd
                        when nil            then Arrow::Parquet::WriterOptions.new.compression
                        else                     raise Arrow::UnsupportedError.new("DuckLake option parquet_compression=#{name} is not supported")
                        end
          Arrow::Parquet::WriterOptions.new(
            compression: compression,
            compression_level: (number("parquet_compression_level") || 1_i64).clamp(LEVELS).to_i,
            row_group_size: row_group_size(batches),
            data_page_version: @values["parquet_version"]?.try(&.lchop('V')) == "2" ? 2 : 1,
          )
        end

        # Levels of Zstandard.
        LEVELS = -131_072_i64..22_i64

        # Rows of a row group. The option in bytes counts those of the uncompressed Arrow data.
        private def row_group_size(batches : Array(Arrow::RecordBatch)) : Int32
          size = (number("parquet_row_group_size") || 122_880_i64).clamp(1_i64, Int32::MAX.to_i64)
          rows = batches.sum(0_i64, &.physical_row_count.to_i64)
          if (limit = number("parquet_row_group_size_bytes")) && rows > 0
            bytes = batches.sum(0_i64) { |batch| SQL.byte_size(batch) }
            size = Math.min(size.to_f64, limit.to_f64 * rows / Math.max(bytes, 1_i64)).to_i64.clamp(1_i64, size)
          end
          size.to_i
        end

        # Returns the value of an option. DuckDB has unsigned ones, whose largest stands for no limit.
        private def number(name : String) : Int64?
          text = @values[name]? || return
          text.to_i64? || text.to_u64?.try { Int64::MAX }
        end

        private def flag(name : String, default : Bool) : Bool
          value = @values[name]?
          value.nil? ? default : value.downcase == "true"
        end
      end

      # :nodoc:
      #
      # Statistics of rows for the catalog.
      module Stats
        extend self

        # DuckDB drops longer text bounds too, and they would bloat the catalog.
        MAX_TEXT = 256

        # Collects the statistics of every column without fields, also of those inside of others.
        def collect(columns : Array(ColumnInfo), batches : Array(Arrow::RecordBatch), skip : Set(Int64) = Set(Int64).new) : Array(FileStats)
          collector = Collector.new(columns, skip)
          batches.each { |batch| collector.add(batch) }
          collector.finish
        end

        # Collects statistics a batch at a time.
        class Collector
          def initialize(@columns : Array(ColumnInfo), @skip : Set(Int64) = Set(Int64).new)
            @leaves = Hash(Int64, LeafStats).new
            @columns.each { |column| column.leaves.each { |leaf| @leaves[leaf.column_id] = LeafStats.new(leaf) } unless @skip.includes?(column.column_id) }
          end

          def add(batch : Arrow::RecordBatch) : Nil
            @columns.each_with_index do |column, i|
              next if @skip.includes?(column.column_id)
              Leaves.each(column, batch[i]) { |leaf, array, rows, missing| @leaves[leaf.column_id].add(array, rows, missing) }
            end
          end

          def finish : Array(FileStats)
            @leaves.values.compact_map { |leaf| leaf.finish unless @skip.includes?(leaf.column.column_id) }
          end
        end

        # Returns the statistics of `rows` rows of `column` from before it was added, which have its
        # default. If it is not at the `top`, some of them can be null instead.
        def constant(column : ColumnInfo, top : Bool, rows : Int64 = 1_i64) : Array(FileStats)
          array = SQL.constant(Reshape.initial(column), column.arrow_type, 1, Arrow::MemoryPool.default)
          leaves = column.leaves.to_h { |leaf| {leaf.column_id, LeafStats.new(leaf)} }
          begin
            Leaves.each(column, array) { |leaf, values, selected, missing| leaves[leaf.column_id].add(values, selected, missing) }
          ensure
            array.release
          end
          leaves.values.map do |leaf|
            entry = leaf.finish
            if column.nested? || !top
              # the number of elements is not that of the rows
              next entry.copy_with(value_count: entry.value_count == 0 ? 0_i64 : nil, null_count: entry.null_count == 0 && top ? 0_i64 : rows)
            end
            entry.copy_with(value_count: entry.value_count.try(&.* rows), null_count: entry.null_count.try(&.* rows))
          end
        end

        # Yields those of `columns` that are not among `known`, and whether they are not inside of others.
        def added(known : Set(Int64), columns : Array(ColumnInfo), parent : ColumnInfo?, &block : ColumnInfo, Bool ->) : Nil
          columns.each do |column|
            known.includes?(column.column_id) ? added(known, column.children, column, &block) : block.call(column, parent.nil?)
          end
        end

        # Adds the compressed size of the columns of a file.
        def with_sizes(stats : Array(FileStats), columns : Array(ColumnInfo), metadata : Arrow::Parquet::FileMetaData) : Array(FileStats)
          sizes = {} of Int64 => Int64
          each_leaf(columns) do |leaf, index|
            sizes[leaf.column_id] = metadata.row_groups.sum(0_i64) do |group|
              (0...(leaf.type == "variant" ? 2 : 1)).sum(0_i64) { |i| group.columns[index + i]?.try(&.total_compressed_size) || 0_i64 }
            end
          end
          stats.map(&.copy_with_size(sizes))
        end

        # Yields the columns without fields, and the index of each among the leaf columns of a file.
        def each_leaf(columns : Array(ColumnInfo), & : ColumnInfo, Int32 ->) : Nil
          index = 0
          columns.each do |column|
            column.leaves.each do |leaf|
              yield leaf, index
              index += leaf.type == "variant" ? 2 : 1
            end
          end
        end

        # Statistics of a column under construction.
        class LeafStats
          getter column : ColumnInfo
          @values = 0_i64
          @nulls = 0_i64
          @nans = 0_i64
          @min : Scalar = nil
          @max : Scalar = nil
          @geometry : GeometryStats?

          def initialize(@column)
            @type = @column.arrow_type
            @geometry = GeometryStats.new if @column.type == "geometry"
          end

          # Adds the `rows` of `array`, or all of them, and `missing` more nulls.
          def add(array : Arrow::ColumnArray, rows : Array(Int32)?, missing : Int64) : Nil
            count = rows ? rows.size : array.length
            @nulls += missing
            return if count == 0
            case array
            when Arrow::Int256Array, Arrow::BinaryViewArray then scan(array, rows, count)
            else
              if rows
                selection = Arrow::SelectionVector.from_indices(rows.map(&.to_u32))
                begin
                  merge(Arrow::Stats::Collector.collect_column(array, selection), count)
                ensure
                  selection.release
                end
              else
                merge(Arrow::Stats::Collector.collect_column(array), count)
              end
            end
          end

          private def merge(stats : Arrow::Stats::ColumnStats, count : Int32) : Nil
            @nulls += stats.null_count
            @nans += stats.nan_count
            @values += count - stats.null_count
            bounds(stats.min, stats.max)
          end

          private def bounds(min : Scalar, max : Scalar) : Nil
            return if min.nil? || max.nil?
            @min = min if @min.nil? || Scalars.compare(min, @min) < 0
            @max = max if @max.nil? || Scalars.compare(max, @max) > 0
          end

          # Bounds of blobs are not kept, and those of 128-bit integers must be exact.
          private def scan(array : Arrow::ColumnArray, rows : Array(Int32)?, count : Int32) : Nil
            count.times do |i|
              value = Scalars.get(array, rows ? rows[i] : i)
              if value.nil?
                @nulls += 1
                next
              end
              @values += 1
              bounds(value, value) if value.is_a?(Arrow::Int256)
              @geometry.try(&.add(value)) if value.is_a?(Bytes)
            end
          end

          def finish : FileStats
            min, max = Stats.text(@min, @column), Stats.text(@max, @column)
            min = max = nil unless min && max
            FileStats.new(@column.column_id, @values, @nulls, min, max, @type.float? ? @nans > 0 : nil, 0_i64, @geometry.try(&.to_s))
          end
        end

        # Returns the catalog form of a bound, or `nil` if it cannot be stored.
        def text(value : Scalar, column : ColumnInfo) : String?
          case value
          when Nil, Datums, Arrow::IntervalMonthDayNano then nil
          when Bytes                                    then column.type == "uuid" ? Text.format(value, column) : nil
          when String
            value if value.bytesize <= MAX_TEXT && value.valid_encoding? && !value.includes?('\0')
          when Float32, Float64
            # -0.0 and 0.0 are equal, but their texts are not
            Text.format(value == 0 ? value.abs : value, column) unless value.nan?
          else Text.format(value, column)
          end
        end

        # Returns `stats` of a file with the columns `from` in terms of the types of the columns `to`.
        def retype(stats : Array(FileStats), from : Array(ColumnInfo), to : Array(ColumnInfo)) : Array(FileStats)
          olds = from.flat_map(&.leaves).to_h { |column| {column.column_id, column} }
          news = to.flat_map(&.leaves).to_h { |column| {column.column_id, column} }
          stats.map do |entry|
            old = olds[entry.column_id]
            new = news[entry.column_id]?
            next entry if new.nil? || new.type == old.type
            min, max = {entry.min, entry.max}.map do |bound|
              bound.try { |text| Text.parse?(text, old) }.try { |value| text(Convert.scalar(value, old.arrow_type, new.arrow_type), new) }
            end
            min = max = nil unless min && max
            entry.copy_with(min: min, max: max, contains_nan: new.arrow_type.float? ? entry.contains_nan || false : nil)
          end
        end

        # Returns the smaller (`want` -1) or larger (`want` 1) of two bounds.
        def merge(a : String, b : String, column : ColumnInfo, want : Int32) : String?
          x, y = Text.parse?(a, column), Text.parse?(b, column)
          return if x.nil? || y.nil?
          Scalars.compare(y, x).sign == want ? b : a
        end
      end

      # :nodoc:
      #
      # Returns a new, time-ordered file name without extension.
      def self.file_name : String
        "ducklake-#{UUID.v7}"
      end

      # :nodoc:
      def self.take(batch : Arrow::RecordBatch, indices : Array(UInt32), pool : Arrow::MemoryPool) : Arrow::RecordBatch
        selection = Arrow::SelectionVector.from_indices(indices, pool: pool)
        columns = [] of Arrow::ColumnArray
        begin
          batch.columns.each { |column| columns << Arrow::Kernels.take(column, selection, pool) }
          Arrow::RecordBatch.new(batch.schema, columns, indices.size)
        rescue ex
          columns.each(&.release)
          raise ex
        ensure
          selection.release
        end
      end

      # :nodoc:
      #
      # Approximate size of the values of a batch.
      def self.byte_size(batch : Arrow::RecordBatch) : Int64
        batch.columns.sum(0_i64) { |column| byte_size(column) }
      end

      # :nodoc:
      def self.byte_size(array : Arrow::ColumnArray) : Int64
        case array
        when Arrow::Utf8ViewArray, Arrow::BinaryViewArray
          16_i64 * array.length + array.data_buffers.sum(0_i64, &.size.to_i64)
        when Arrow::StructArray then (0...array.field_count).sum(0_i64) { |i| byte_size(array.child(i)) }
        when Arrow::ListArray   then 4_i64 * array.length + byte_size(array.values)
        when Arrow::MapArray    then 4_i64 * array.length + byte_size(array.keys) + byte_size(array.values)
        else                         (array.data_type.fixed_size_binary? ? array.data_type.fixed_byte_width : array.data_type.primitive_byte_width || 1).to_i64 * array.length
        end
      end
    end
  end
end
