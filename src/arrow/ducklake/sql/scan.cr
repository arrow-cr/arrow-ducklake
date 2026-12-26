module Arrow
  module DuckLake
    module SQL
      # A scan of a table at one snapshot, holding the files that may contain matching rows.
      #
      # Predicates only skip files and row groups, so the result can have rows that do not match.
      class ScanPlan
        include Arrow::Dataset::ScanPlan

        getter schema : Arrow::Schema
        getter snapshot_id : Int64
        getter pruned_files : Int32
        # Columns that are read.
        getter columns : Array(ColumnInfo)
        getter predicates : Array(Arrow::Predicate)
        getter limit : Int64?
        # Files that are read.
        getter files : Array(DataFileInfo)

        # :nodoc:
        def initialize(@catalog : Catalog, @reader : FileReader, @set : FileSet, @files, @pruned_files, @columns, @predicates, @limit,
                       @metrics : Arrow::Stats::ReadMetrics?, @bloom_cache : Arrow::Stats::BloomFilterCache?)
          @schema = Arrow::Schema.new(@columns.map(&.arrow_field))
          @snapshot_id = @reader.state.snapshot.snapshot_id
        end

        # Schema of the whole table. Raises `Arrow::UnsupportedError` if a column has no Arrow type.
        def full_schema : Arrow::Schema
          @reader.state.schema
        end

        def file_count : Int32
          @files.size
        end

        # Number of rows that are read from the catalog database instead of files.
        def inlined_row_count : Int64
          @set.inlined.sum(0_i64, &.rows.size)
        end

        def open_stream(
          pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
          cancellation : Arrow::CancellationToken? = nil,
          parallel : Bool = true,
          metrics : Arrow::Stats::ReadMetrics? = nil,
          bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
        ) : Arrow::BatchStream
          @reader.prepare(@files)
          parts = [] of Proc(Int64?, Arrow::BatchStream)
          groups(pool).each do |sources, tasks|
            parts << ->(limit : Int64?) do
              Segment.new(@catalog, @schema, @columns, sources, tasks, @predicates, limit, true, metrics || @metrics, bloom_cache || @bloom_cache)
                .open_stream(pool, cancellation, parallel).as(Arrow::BatchStream)
            end
          end
          @set.inlined.each do |rows|
            next if rows.rows.empty?
            parts << ->(limit : Int64?) { InlinedStream.new(rows, @columns, @schema, limit, pool).as(Arrow::BatchStream) }
          end
          ChainStream.new(@schema, parts, @limit, cancellation)
        end

        # Divides the files into runs that one Parquet scan can read.
        private def groups(pool : Arrow::MemoryPool) : Array({Array(FileReader::Source), Array(Arrow::Dataset::ParquetFileTask)})
          result = [] of {Array(FileReader::Source), Array(Arrow::Dataset::ParquetFileTask)}
          previous : Array(FileReader::Source)? = nil
          deleted = @reader.deleted_positions(@files, @set, pool)
          @files.each do |file|
            sources = @reader.sources(file, @columns)
            # a file can have the columns under other names
            key = sources.map { |source| source.is_a?(FileReader::Present) ? source.copy_with(name: "").as(FileReader::Source) : source }
            next if (positions = deleted[file.data_file_id]?) && positions.size == file.record_count
            task = @reader.task(file, sources, positions)
            if key == previous
              result.last[1] << task
            else
              result << {sources, [task]}
              previous = key
            end
          end
          result
        end

        def describe : String
          parts = ["DuckLakeScan(#{@reader.state.info.name}@#{@snapshot_id}): files=#{@files.size}"]
          parts << "pruned_files=#{@pruned_files}" if @pruned_files > 0
          parts << "inlined_rows=#{inlined_row_count}" if inlined_row_count > 0
          parts << "projection=[#{@schema.column_names.join(", ")}]" if @columns.size < @reader.state.columns.size
          parts << "predicates=#{@predicates.size}" unless @predicates.empty?
          @limit.try { |limit| parts << "limit=#{limit}" }
          parts.join(' ')
        end
      end

      # :nodoc:
      #
      # Runs through streams one after the other, up to a number of rows.
      class ChainStream
        include Arrow::BatchStream

        getter schema : Arrow::Schema
        @current : Arrow::BatchStream?
        @closed = false
        @error : Exception? = nil

        def initialize(@schema, @parts : Array(Proc(Int64?, Arrow::BatchStream)), @remaining : Int64?, @cancellation : Arrow::CancellationToken?)
        end

        def next_batch : Arrow::RecordBatch?
          if err = @error
            raise err
          end
          return if @closed
          loop do
            remaining = @remaining
            return if remaining && remaining <= 0
            unless stream = @current
              part = @parts.shift? || return
              stream = @current = part.call(remaining)
            end
            unless batch = stream.next_batch
              stream.close
              @current = nil
              next
            end
            if remaining
              if batch.row_count > remaining
                whole = batch
                batch = whole.slice(0, remaining.to_i)
                whole.release
              end
              @remaining = remaining - batch.row_count
            end
            return batch
          end
        rescue ex
          @error ||= ex
          close
          raise ex
        end

        def close : Nil
          @closed = true
          @parts.clear
          @current.try(&.close)
          @current = nil
        end
      end

      # :nodoc:
      #
      # Builds batches of rows that the catalog database holds.
      class InlinedStream
        include Arrow::BatchStream

        BATCH_ROWS = 8192

        getter schema : Arrow::Schema
        @position = 0
        @error : Exception? = nil

        # The last `extra` columns of `schema` are the row id and the snapshot of the insert.
        def initialize(@rows : InlinedRows, @columns : Array(ColumnInfo), @schema, @limit : Int64?, @pool : Arrow::MemoryPool, @extra : Int32 = 0)
        end

        def next_batch : Arrow::RecordBatch?
          if err = @error
            raise err
          end
          total = @rows.rows.size.to_i64
          @limit.try { |limit| total = Math.min(total, limit) }
          count = Math.min(BATCH_ROWS.to_i64, total - @position).to_i
          return if count <= 0
          slice = @rows.rows[@position, count]
          @position += count
          arrays = [] of Arrow::ColumnArray
          begin
            @columns.each { |column| arrays << build(column, slice) }
            @extra.times { |i| arrays << Arrow::Int64Array.from_values(slice.map { |row| SQL.int(row[i]) }, pool: @pool) }
            Arrow::RecordBatch.new(@schema, arrays, count)
          rescue ex
            arrays.each(&.release)
            @error ||= ex
            raise ex
          end
        end

        private def build(column : ColumnInfo, rows : Array(Row)) : Arrow::ColumnArray
          type = column.arrow_type
          index = @rows.columns.index { |candidate| candidate.column_id == column.column_id }
          unless index
            return SQL.constant(Reshape.initial(column), type, rows.size, @pool)
          end
          stored = @rows.columns[index]
          return build_nested(column, stored, rows, index) if column.nested?
          from = stored.arrow_type
          if from == type && (array = build_plain(type, rows, index + 3))
            return array
          end
          simple = Inlined.simple?(stored, from)
          values = rows.map do |row|
            value = row[index + 3]
            Convert.scalar(simple ? Inlined.decode(value, from) : Inlined.decode(value, stored), from, type).as(Scalar)
          end
          ScalarBuilder.build(type, values, @pool)
        end

        # Builds a column of a frequent type whose values need no conversion, or returns `nil`.
        private def build_plain(type : Arrow::DataType, rows : Array(Row), index : Int32) : Arrow::ColumnArray?
          case type.kind
          when .int64?     then fill(Arrow::PrimitiveArrayBuilder(Int64).new(rows.size, @pool), rows, index, Int64)
          when .float64?   then fill(Arrow::PrimitiveArrayBuilder(Float64).new(rows.size, @pool), rows, index, Float64)
          when .utf8_view? then fill(Arrow::Utf8ViewArrayBuilder.new(rows.size, @pool), rows, index, String)
          end
        end

        private def fill(builder, rows : Array(Row), index : Int32, type : T.class) : Arrow::ColumnArray? forall T
          done = false
          rows.each do |row|
            case value = row[index]
            when Nil then builder.append_null
            when T
              return if value.is_a?(String) && !value.valid_encoding?
              builder.append(value)
            else return
            end
          end
          builder.finish.tap { done = true }
        ensure
          builder.release unless done
        end

        # The fields can have changed since the rows were written.
        private def build_nested(column : ColumnInfo, stored : ColumnInfo, rows : Array(Row), index : Int32) : Arrow::ColumnArray
          array = ScalarBuilder.build(stored.arrow_type, rows.map { |row| Inlined.decode(row[index + 3], stored).as(Scalar) }, @pool)
          begin
            Reshape.array(array, Reshape.by_id(stored, column), column, @pool)
          ensure
            array.release
          end
        end
      end

      # :nodoc:
      #
      # Values of inlined data tables.
      module Inlined
        extend self

        def encode(value : Scalar, column : ColumnInfo) : Value
          case value
          when Nil, Bool, Bytes then column.type == "uuid" && value.is_a?(Bytes) ? Text.format(value, column) : value
          when Int              then column.type.starts_with?("int") || column.type.in?("uint8", "uint16", "uint32") ? value.to_i64 : Text.format(value, column)
          when Datums           then column.type == "variant" ? VariantBytes.join(value) : Text.format(value, column)
          when Arrow::IntervalMonthDayNano
            "#{value.months} months #{value.days} days #{value.nanoseconds // 1000} microseconds"
          else Text.format(value, column)
          end
        end

        def decode(value : Value, column : ColumnInfo) : Scalar
          return if value.nil?
          return decode(value, column.arrow_type) if value.is_a?(Int64 | Float64) && !column.nested?
          case column.type
          when "null" then return
          when "struct", "list", "map"
            return Text.parse(SQL.str(value), column)
          when "variant"
            bytes = value.is_a?(String) ? Text.bytes(value) : value.as?(Bytes)
            return bytes.try { |blob| VariantBytes.split?(blob) } || invalid(value, column.type)
          when "blob" then return value.to_slice if value.is_a?(String)
          else             return Text.parse(value, column) if value.is_a?(String)
          end
          decode(value, column.arrow_type)
        end

        # Returns `true` if `decode` needs no more than `type`, the Arrow type of `column`.
        def simple?(column : ColumnInfo, type : Arrow::DataType) : Bool
          kind = type.kind
          column.type != "null" && (kind.boolean? || type.integer? || kind.float32? || kind.float64? || kind.utf8_view? || kind.date32? || kind.timestamp? || kind.decimal128?)
        end

        def decode(value : Value, type : Arrow::DataType) : Scalar
          case value
          when Nil    then nil
          when Bytes  then type.kind.utf8_view? ? String.new(value) : value
          when Bool   then type.kind.boolean? ? value : invalid(value, type)
          when String then type.kind.binary_view? ? value.to_slice : Text.parse(value, type)
          when Int64
            return value != 0 if type.kind.boolean?
            return value if type.kind.int64?
            Text.parse(value.to_s, type)
          when Float64
            return value if type.kind.float64?
            return value.to_f32 if type.kind.float32?
            invalid(value, type)
          end
        end

        private def invalid(value : Value, type) : NoReturn
          raise DuckLakeError.new("Corrupt DuckLake catalog: #{value.inspect} is not a value of type #{type}")
        end
      end

      # :nodoc:
      #
      # Skips files by their statistics and partition values.
      class Pruner
        # Columns that the predicates name, and fields of structs, by the name there.
        @columns : Hash(String, ColumnInfo)

        # Statistics of the files for each name.
        @stats = [] of {String, Hash(Int64, Arrow::Stats::ColumnStats)}
        @partitions : Hash(Int64, FileIndex::PartitionValues)?

        def initialize(conn : Connection, @state : TableState, @predicates : Array(Arrow::Predicate), index : FileIndex)
          @columns = {} of String => ColumnInfo
          Arrow::Predicate.collect_columns(@predicates).each do |name|
            column = Path.column?(@state.columns, name)
            next unless column && !column.nested? && column.supported?
            @columns[name] = column
            @stats << {name, stats(conn, column, index)}
          end
          @partitions = index.partitions(conn) if @predicates.any? { |predicate| point?(predicate) }
          @row = {} of String => Arrow::Stats::ColumnStats
        end

        private def stats(conn : Connection, column : ColumnInfo, index : FileIndex) : Hash(Int64, Arrow::Stats::ColumnStats)
          versions = @state.history.compact_map { |version| {version.begin_snapshot, version.type} if version.column_id == column.column_id }
          index.stats(conn, {column.column_id, column.type, versions}) do |entry, file|
            nulls = entry.null_count
            next if nulls.nil?
            next Arrow::Stats::ColumnStats.new(null_count: Math.max(nulls, Math.max(file.record_count, 1_i64))) if entry.value_count == 0
            type = column.arrow_type
            min, max = bounds(entry, column, type, file)
            nan = type.float? && entry.contains_nan != false ? 1_i64 : 0_i64
            Arrow::Stats::ColumnStats.new(null_count: nulls, min: min, max: max, nan_count: nan)
          end
        end

        private def point?(predicate : Arrow::Predicate) : Bool
          case predicate.kind
          when .and?     then point?(predicate.left.not_nil!) || point?(predicate.right.not_nil!)
          when .compare? then predicate.op.eq?
          when .in_list? then !predicate.negated?
          when .is_null? then true
          else                false
          end
        end

        def prune?(file : DataFileInfo) : Bool
          @row.clear
          @stats.each do |name, stats|
            stats[file.data_file_id]?.try { |entry| @row[name] = entry }
          end
          Arrow::Stats::Pruner.can_prune_all?(@predicates, Math.max(file.record_count, 1_i64), @row) || @predicates.any? { |predicate| other_partition?(predicate, file) }
        end

        # Bounds are text in the type the column had when the file was written.
        private def bounds(entry : FileStats, column : ColumnInfo, type : Arrow::DataType, file : DataFileInfo) : {Arrow::PredicateValue, Arrow::PredicateValue}
          min, max = entry.min, entry.max
          return {nil, nil} unless min && max
          return {nil, nil} if type.kind.binary_view?
          older = @state.history.select { |version| version.column_id == column.column_id && version.type != column.type }
          # The version of the column when the file was written can have expired.
          widened = type.kind.float64? && (column.begin_snapshot > file.begin_snapshot || older.any?(&.type.== "float32"))
          return parsed(min, max, column) if older.empty? && !widened
          return {nil, nil} if type.kind.utf8_view?
          if widened
            low, high = min.to_f64?, max.to_f64?
            return {nil, nil} unless low && high
            return {Math.min(low, low.to_f32.to_f64), Math.max(high, high.to_f32.to_f64)}
          end
          parsed(min, max, column)
        rescue OverflowError
          {nil, nil}
        end

        # Both bounds, or none, since numbers beyond those of predicates have no order there.
        private def parsed(min : String, max : String, column : ColumnInfo) : {Arrow::PredicateValue, Arrow::PredicateValue}
          low, high = SQL.predicate_value(Text.parse?(min, column)), SQL.predicate_value(Text.parse?(max, column))
          low.nil? || high.nil? ? {nil, nil} : {low, high}
        end

        # Returns `true` if `predicate` needs a value that belongs to another partition than `file`.
        private def other_partition?(predicate : Arrow::Predicate, file : DataFileInfo) : Bool
          partitions = @partitions.try(&.[file.data_file_id]?) || return false
          case predicate.kind
          when .and?
            other_partition?(predicate.left.not_nil!, file) || other_partition?(predicate.right.not_nil!, file)
          when .compare?
            predicate.op.eq? && other_value?(file, predicate.column, [predicate.value], partitions)
          when .in_list?
            !predicate.negated? && other_value?(file, predicate.column, predicate.values || [] of Arrow::PredicateValue, partitions)
          else false
          end
        end

        private def other_value?(file : DataFileInfo, name : String, values : Array(Arrow::PredicateValue), partitions : Array({PartitionField, String?})) : Bool
          column = @columns[name]? || return false
          return false if column.parent_column
          # A changed type can change the partition of a value.
          return false if @state.versions.any? { |version| version.column_id == column.column_id && version.type != column.type }
          type = column.arrow_type
          return false if column.begin_snapshot > file.begin_snapshot && !column.arrow_type.integer?
          partitions.any? do |field, stored|
            next false unless field.column_id == column.column_id
            values.none? do |value|
              next false if value.nil?
              value = exact(value, type)
              next true if value.nil?
              stored == Transform.text(field.transform, value, column)
            end
          end
        end

        # Returns `value` in the representation of `type`, or `nil` if it is not exactly one of its values.
        private def exact(value : Arrow::PredicateValue, type : Arrow::DataType) : Scalar
          case value
          when String
            type.kind.utf8_view? ? value : nil
          when Int
            if type.integer? || type.kind.date32? || type.kind.timestamp? || type.kind.time64?
              Text.parse?(value.to_s, type.integer? ? type : (type.kind.date32? ? Arrow::DataType.int32 : Arrow::DataType.int64))
            end
          when Bool, Bytes then value
          end
        end
      end
    end
  end
end
