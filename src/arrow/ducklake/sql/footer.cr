module Arrow
  module DuckLake
    module SQL
      # Parquet field ids, by which DuckLake finds the columns of its data files.
      module Footer
        extend self

        # Field id of the column that keeps the row ids of moved rows.
        ROW_ID = 2_147_483_540_i64
        # Field id of the column that keeps the snapshots of rows in merged files.
        SNAPSHOT_ID = 2_147_483_539_i64
        # Field ids of the columns of a delete file.
        DELETE_PATH     = 2_147_483_546_i64
        DELETE_POSITION = 2_147_483_545_i64

        ROW_ID_NAME      = "_ducklake_internal_row_id"
        SNAPSHOT_ID_NAME = "_ducklake_internal_snapshot_id"

        private MAGIC = "PAR1".to_slice

        # Contents of the footer of a data file.
        class Info
          getter metadata : Arrow::Parquet::FileMetaData
          getter schema : Arrow::Schema
          # Field id of every column of `schema`, or `nil` where the file has none.
          getter field_ids : Array(Int64?)
          getter footer_size : Int64

          def initialize(@metadata, @schema, @field_ids, @footer_size)
          end

          # Returns `true` if the file carries field ids.
          def field_ids? : Bool
            @field_ids.any?
          end

          # Returns the index of the column with `field_id`.
          def index(field_id : Int64) : Int32?
            @field_ids.index(field_id)
          end
        end

        # Reads the footer of the file at `path`, which has `size` bytes.
        def read(store : ::ObjectStore, path : String, size : Int64, footer_size : Int64? = nil) : Info
          raise DuckLakeError.new("DuckLake data file #{path.inspect} is too small to be Parquet") if size < 12
          guess = (footer_size && footer_size > 0 ? footer_size + 8 : 8192_i64).clamp(8_i64, size)
          tail = store.get_range(path, size - guess, guess)
          length = footer_length(tail, size, path)
          unless length + 8 <= tail.size
            tail = store.get_range(path, size - length - 8, length + 8)
            raise DuckLakeError.new("DuckLake data file #{path.inspect} changed while it was read") unless footer_length(tail, size, path) == length
          end
          parse(tail[tail.size - 8 - length, length])
        rescue ex : ::ObjectStore::NotFoundError
          raise NotFoundError.new("DuckLake data file #{path.inspect} does not exist", cause: ex)
        rescue ex : ::ObjectStore::Error | IO::Error
          raise StorageError.new("DuckLake cannot read data file #{path.inspect}: #{ex.message}", cause: ex)
        end

        # Returns the footer of a complete Parquet file in memory.
        def read(file : Bytes) : Info
          length = footer_length(file, file.size.to_i64, "")
          parse(file[file.size - 8 - length, length])
        end

        # Returns the field id of a column, or of a field inside of one.
        def field_id(field : Arrow::Field) : Int64?
          field.metadata.try(&.[Arrow::Parquet::SchemaElement::FIELD_ID_KEY]?).try(&.to_i64?)
        end

        # Returns `field` with a field id, by which readers find it.
        def with_field_id(field : Arrow::Field, id : Int64) : Arrow::Field
          field.with_metadata((field.metadata || {} of String => String).merge({Arrow::Parquet::SchemaElement::FIELD_ID_KEY => id.to_s}))
        end

        # Returns `file` without the minimum and maximum in the statistics of the leaf columns at `indices`.
        #
        # Parquet statistics leave out NaN. DuckDB sorts NaN above all numbers but trusts them, so
        # it would skip row groups with matching rows. Its own files have no bounds if there is a NaN.
        def without_bounds(file : Bytes, indices : Array(Int32)) : Bytes
          length = footer_length(file, file.size.to_i64, "")
          start = file.size - 8 - length
          footer = file[start, length]
          io = IO::Memory.new(file.size)
          io.write(file[0, start])
          copied = 0
          statistics(footer) do |column, from, to, nulls|
            next unless indices.includes?(column)
            io.write(footer[copied, from - copied])
            if nulls
              # only field 3 (null_count), i64
              io.write_byte(0x36_u8)
              varint(io, nulls.to_u64 << 1)
            end
            io.write_byte(0_u8)
            copied = to
          end
          io.write(footer[copied..])
          io.write_bytes((io.pos - start).to_u32, IO::ByteFormat::LittleEndian)
          io.write(MAGIC)
          io.to_slice
        end

        private def parse(footer : Bytes) : Info
          file = IO::Memory.new(footer.size + 12)
          file.write(MAGIC)
          file.write(footer)
          file.write_bytes(footer.size.to_u32, IO::ByteFormat::LittleEndian)
          file.write(MAGIC)
          metadata = Arrow::Parquet::Reader.read_metadata_from_bytes(file.to_slice)
          schema = metadata.to_arrow_schema
          Info.new(metadata, schema, schema.fields.map { |field| field_id(field) }, footer.size.to_i64)
        end

        private def footer_length(tail : Bytes, size : Int64, path : String) : Int64
          unless tail.size >= 8 && tail[-4, 4] == MAGIC
            hint = tail.size >= 4 && tail[-4, 4] == "PARE".to_slice ? ": it is encrypted, but the catalog has no key for it" : ""
            raise DuckLakeError.new("DuckLake data file #{path.inspect} is not a plain Parquet file#{hint}")
          end
          length = IO::ByteFormat::LittleEndian.decode(UInt32, tail[-8, 4]).to_i64
          raise DuckLakeError.new("DuckLake data file #{path.inspect} has an invalid footer") if length > size - 12 || length > 64 * 1024 * 1024
          length
        end

        # Yields the index of the column, the span and the null count of all statistics in a footer.
        private def statistics(footer : Bytes, & : Int32, Int32, Int32, Int64? ->) : Nil
          io = IO::Memory.new(footer, writable: false)
          reader = Arrow::Parquet::Thrift::Reader.new(io)
          struct_type, list_type = Arrow::Parquet::Thrift::STRUCT, Arrow::Parquet::Thrift::LIST
          reader.read_struct do |field, type|
            next reader.skip(type) unless field == 4 && type == list_type
            _, groups = reader.read_list_header
            groups.times do
              reader.read_struct do |group_field, group_type|
                next reader.skip(group_type) unless group_field == 1 && group_type == list_type
                _, count = reader.read_list_header
                count.times do |column|
                  reader.read_struct do |chunk_field, chunk_type|
                    next reader.skip(chunk_type) unless chunk_field == 3 && chunk_type == struct_type
                    reader.read_struct do |meta_field, meta_type|
                      next reader.skip(meta_type) unless meta_field == 12 && meta_type == struct_type
                      from = io.pos.to_i32
                      nulls : Int64? = nil
                      reader.read_struct do |inner, inner_type|
                        if inner == 3 && inner_type == Arrow::Parquet::Thrift::I64
                          nulls = reader.read_i64
                        else
                          reader.skip(inner_type)
                        end
                      end
                      yield column, from, io.pos.to_i32, nulls
                    end
                  end
                end
              end
            end
          end
        rescue ex : IO::EOFError | OverflowError | ArgumentError | IndexError
          raise DuckLakeError.new("Corrupt Parquet footer: #{ex.message}", cause: ex)
        end

        private def varint(io : IO, value : UInt64) : Nil
          while value >= 0x80
            io.write_byte((value & 0x7f).to_u8 | 0x80_u8)
            value >>= 7
          end
          io.write_byte(value.to_u8)
        end
      end

      # :nodoc:
      #
      # Runs the block for each of `items`, some at a time. Raises the first error once all stopped.
      def self.concurrently(items : Array(T), &block : T -> _) : Nil forall T
        return items.each(&block) if items.size < 2
        queue = Channel(T).new(items.size)
        items.each { |item| queue.send(item) }
        queue.close
        workers = Math.min(16, items.size)
        done = Channel(Exception?).new(workers)
        workers.times do
          spawn do
            error = nil
            while error.nil? && (item = queue.receive?)
              begin
                block.call(item)
              rescue ex
                error = ex
              end
            end
            done.send(error)
          end
        end
        errors = Array(Exception?).new(workers) { done.receive }
        errors.each { |error| raise error if error }
      end

      # Footers of the data files that were read, which never change.
      class FooterCache
        LIMIT = 16_384

        @lock = Sync::Mutex.new
        @entries = {} of String => Footer::Info

        def initialize(@storage : Storage, @metadata : Arrow::Dataset::ParquetMetaCache)
        end

        # Returns the footer of the file at `path`.
        def get(path : String, size : Int64, footer_size : Int64?) : Footer::Info
          if info = @lock.synchronize { @entries[path]? }
            return info
          end
          info = Footer.read(@storage.files, path, size, footer_size)
          @lock.synchronize do
            @entries.shift if @entries.size >= LIMIT
            @entries[path] = info
          end
          @metadata.put(path, size, Arrow::Dataset::CachedParquetMeta.new(info.metadata, info.schema)) unless @metadata.get(path, size)
          info
        end

        # Loads the footers of `files`, given as path, size and footer size, some at a time.
        def load(files : Array({String, Int64, Int64?})) : Nil
          missing = @lock.synchronize { files.reject { |path, _, _| @entries.has_key?(path) } }
          return if missing.size < 2
          SQL.concurrently(missing) { |file| get(*file) }
        end
      end
    end
  end
end
