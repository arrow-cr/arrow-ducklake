require "arrow-parquet/encryption"

module Arrow
  module DuckLake
    module SQL
      # Key of an encrypted data file or delete file. It never shows its bytes.
      class EncryptionKey
        # :nodoc:
        getter bytes : Bytes

        def initialize(@bytes : Bytes)
          raise DuckLakeError.new("A Parquet encryption key has 16, 24 or 32 bytes, not #{@bytes.size}") unless @bytes.size.in?(16, 24, 32)
        end

        # Reads a key as the catalog holds it.
        def self.parse(text : String) : EncryptionKey
          new(Base64.decode(text))
        rescue Base64::Error
          raise DuckLakeError.new("Corrupt DuckLake catalog: an encryption key is not in Base64")
        end

        # Makes a new key for AES-256.
        def self.generate : EncryptionKey
          new(Random::Secure.random_bytes(32))
        end

        # :nodoc:
        def to_base64 : String
          Base64.strict_encode(@bytes)
        end

        def_equals_and_hash @bytes

        def to_s(io : IO) : Nil
          io << "EncryptionKey(...)"
        end

        def inspect(io : IO) : Nil
          to_s(io)
        end
      end

      # :nodoc:
      #
      # Parquet's modular encryption, as far as DuckDB uses it: every part of a file is encrypted
      # with the key of the file. DuckDB authenticates no additional data. Files that do, or
      # that have pages in CTR mode, can be read too.
      #
      # The ciphers are those of arrow-parquet. Its writer has no use here: it always gives files
      # additional data, and counts what encryption adds to a page, both of which DuckDB does not
      # understand.
      module Encryption
        extend self

        alias Cipher = Arrow::Parquet::AesPartCipher
        alias Kind = Arrow::Parquet::EncryptedPart

        MAGIC = "PARE".to_slice

        # `FileCryptoMetaData` for AES_GCM_V1 without additional data.
        ALGORITHM = Bytes[0x1c, 0x1c, 0, 0, 0]

        # Yields the cipher for a part of a file. `identity` begins the additional data, if there is any.
        def with_cipher(key : EncryptionKey, identity : Bytes? = nil, ctr : Bool = false, group : Int32 = 0, column : Int32 = 0, & : Cipher -> T) : T forall T
          group = column = 0 unless identity
          cipher = Cipher.new(key.bytes, identity, group, column, ctr)
          begin
            yield cipher
          ensure
            cipher.close
          end
        end

        # Decrypts the module at the start of `bytes` into `target`. Returns the size of the module,
        # and that of its contents.
        def open(bytes : Bytes, cipher : Cipher, kind : Kind, page : Int32, target : Bytes) : {Int32, Int32}
          corrupt("a module has no length") if bytes.size < Cipher::SIZE_BYTES
          total = IO::ByteFormat::LittleEndian.decode(UInt32, bytes).to_i64 + Cipher::SIZE_BYTES
          corrupt("a module of #{total} bytes") if total > bytes.size
          size = cipher.plain_size(kind, total.to_i32)
          corrupt("a module of #{total} bytes") if size > target.size
          cipher.open(kind, page, bytes[0, total.to_i32], target[0, size])
          {total.to_i32, size}
        end

        # Encrypts a complete Parquet file, without its page indexes.
        # Returns the bytes and the size of the footer.
        def encrypt(file : Bytes, key : EncryptionKey) : {Bytes, Int64}
          with_cipher(key) { |cipher| encrypt(file, cipher) }
        end

        private def encrypt(file : Bytes, cipher : Cipher) : {Bytes, Int64}
          start = file.size - 8 - IO::ByteFormat::LittleEndian.decode(UInt32, file[-8, 4])
          footer = file[start, file.size - 8 - start]
          io = IO::Memory.new(file.size + 1024)
          io.write(MAGIC)
          edits = [] of FooterEdit
          Chunks.parse(footer).each do |group|
            group_start = io.pos.to_i64
            group.chunks.each do |chunk|
              first = io.pos.to_i64
              dictionary = chunk.dictionary
              if dictionary
                seal_pages(io, file, cipher, dictionary, chunk.data)
                edits << {chunk.dictionary_span.not_nil!, first}
              end
              edits << {chunk.data_span, io.pos.to_i64}
              seal_pages(io, file, cipher, chunk.data, chunk.end)
              edits << {chunk.size_span, io.pos.to_i64 - first}
              if bloom = chunk.bloom
                chunk.bloom_span.try { |span| edits << {span, io.pos.to_i64} }
                from = io.pos
                seal_bloom(io, file, cipher, bloom)
                chunk.bloom_size_span.try { |span| edits << {span, (io.pos - from).to_i64} }
              end
              edits << {chunk.indexes_span, nil}
            end
            group.offset_span.try { |span| edits << {span, group_start} }
            group.size_span.try { |span| edits << {span, group.chunks.sum(0_i64) { |chunk| edited(edits, chunk.size_span) }} }
          end
          footer_start = io.pos
          io.write(ALGORITHM)
          io.write(cipher.seal(:footer, 0, edit(footer, edits)))
          size = (io.pos - footer_start).to_i64
          io.write_bytes(size.to_u32, IO::ByteFormat::LittleEndian)
          io.write(MAGIC)
          {io.to_slice, size}
        end

        private def edited(edits : Array(FooterEdit), span : Range(Int32, Int32)) : Int64
          edits.reverse_each.find(&.[0].== span).try(&.[1]) || 0_i64
        end

        private def seal_pages(io : IO, file : Bytes, cipher : Cipher, from : Int64, to : Int64) : Nil
          position = from.to_i32
          while position < to
            input = IO::Memory.new(file[position, (to - position).to_i32], writable: false)
            size = Arrow::Parquet::PageHeader.read_thrift(Arrow::Parquet::Thrift::Reader.new(input)).compressed_page_size
            io.write(cipher.seal(:data_page, 0, file[position, input.pos.to_i32]))
            position += input.pos.to_i32
            io.write(cipher.seal(:data_page, 0, file[position, size]))
            position += size
          end
        end

        private def seal_bloom(io : IO, file : Bytes, cipher : Cipher, offset : Int64) : Nil
          input = IO::Memory.new(file[offset.to_i32..], writable: false)
          reader = Arrow::Parquet::Thrift::Reader.new(input)
          size = 0
          reader.read_struct { |field, type| field == 1 && type == Arrow::Parquet::Thrift::I32 ? (size = reader.read_i32) : reader.skip(type) }
          io.write(cipher.seal(:data_page, 0, file[offset.to_i32, input.pos.to_i32]))
          io.write(cipher.seal(:data_page, 0, file[offset.to_i32 + input.pos.to_i32, size]))
        end

        # A part of a footer, and the number to put there, or `nil` to leave it out.
        alias FooterEdit = {Range(Int32, Int32), Int64?}

        # Returns `footer` with other numbers in some places.
        def edit(footer : Bytes, edits : Array(FooterEdit)) : Bytes
          io = IO::Memory.new(footer.size + edits.size * 5)
          copied = 0
          edits.sort_by(&.[0].begin).each do |span, value|
            io.write(footer[copied, span.begin - copied])
            Arrow::Parquet::Thrift::Writer.new(io).write_i64_value(value) if value
            copied = span.end
          end
          io.write(footer[copied..])
          io.to_slice
        end

        def corrupt(detail : String) : NoReturn
          raise DuckLakeError.new("An encrypted Parquet file is damaged: #{detail}")
        end
      end

      # :nodoc:
      #
      # Where the parts of a Parquet file are, and where its footer says so.
      module Chunks
        extend self

        alias Span = Range(Int32, Int32)

        class Chunk
          property data = 0_i64
          property dictionary : Int64?
          property size = 0_i64
          property bloom : Int64?
          property bloom_size : Int64?
          property data_span : Span = 0...0
          property dictionary_span : Span?
          property size_span : Span = 0...0
          property bloom_span : Span?
          property bloom_size_span : Span?
          # Offsets of page indexes, and whatever comes after them
          property indexes_span : Span = 0...0
          property? own_key = false

          def first : Int64
            @dictionary || @data
          end

          def end : Int64
            first &+ @size
          end
        end

        class Group
          getter chunks = [] of Chunk
          property offset_span : Span?
          property size_span : Span?
        end

        def parse(footer : Bytes) : Array(Group)
          io = IO::Memory.new(footer, writable: false)
          reader = Arrow::Parquet::Thrift::Reader.new(io)
          groups = [] of Group
          reader.read_struct do |field, type|
            next reader.skip(type) unless field == 4 && type == Arrow::Parquet::Thrift::LIST
            _, count = reader.read_list_header
            count.times { groups << group(io, reader) }
          end
          groups
        rescue ex : IO::EOFError | OverflowError | ArgumentError | IndexError
          raise DuckLakeError.new("Corrupt Parquet footer: #{ex.message}", cause: ex)
        end

        private def group(io : IO::Memory, reader : Arrow::Parquet::Thrift::Reader) : Group
          group = Group.new
          reader.read_struct do |field, type|
            from = io.pos.to_i32
            case {field, type}
            when {1, Arrow::Parquet::Thrift::LIST}
              _, count = reader.read_list_header
              count.times { group.chunks << chunk(io, reader) }
            when {5, Arrow::Parquet::Thrift::I64}
              reader.read_i64
              group.offset_span = from...io.pos.to_i32
            when {6, Arrow::Parquet::Thrift::I64}
              reader.read_i64
              group.size_span = from...io.pos.to_i32
            else
              reader.skip(type)
            end
          end
          group
        end

        private def chunk(io : IO::Memory, reader : Arrow::Parquet::Thrift::Reader) : Chunk
          chunk = Chunk.new
          after = nil
          reader.read_struct do |field, type|
            if field == 3 && type == Arrow::Parquet::Thrift::STRUCT
              metadata(io, reader, chunk)
              after = io.pos.to_i32
            else
              # field 8 tells how the column is encrypted: 1 is the key of the footer
              if field == 8 && type == Arrow::Parquet::Thrift::STRUCT
                reader.read_struct do |kind, kind_type|
                  chunk.own_key = true unless kind == 1
                  reader.skip(kind_type)
                end
              else
                chunk.own_key = true if field == 9
                reader.skip(type)
              end
            end
          end
          # the last byte ends the struct
          chunk.indexes_span = (after || io.pos.to_i32 - 1)...(io.pos.to_i32 - 1)
          chunk
        end

        private def metadata(io : IO::Memory, reader : Arrow::Parquet::Thrift::Reader, chunk : Chunk) : Nil
          reader.read_struct do |field, type|
            from = io.pos.to_i32
            if type == Arrow::Parquet::Thrift::I64 && field.in?(7, 9, 11, 14)
              value = reader.read_i64
              span = from...io.pos.to_i32
              case field
              when  7 then chunk.size, chunk.size_span = value, span
              when  9 then chunk.data, chunk.data_span = value, span
              when 11 then chunk.dictionary, chunk.dictionary_span = value, span
              else         chunk.bloom, chunk.bloom_span = value, span
              end
            elsif field == 15 && type == Arrow::Parquet::Thrift::I32
              chunk.bloom_size = reader.read_i32.to_i64
              chunk.bloom_size_span = from...io.pos.to_i32
            else
              reader.skip(type)
            end
          end
          # Some writers set it to zero or to the first data page if there is none.
          if (dictionary = chunk.dictionary) && !(0 < dictionary < chunk.data)
            chunk.dictionary = nil
          end
        end
      end

      # :nodoc:
      #
      # An encrypted Parquet file that looks like a plain one of the same size.
      #
      # Every column chunk stays where it is. Its contents are smaller than the encrypted
      # ones, and zeros follow them.
      class DecryptedFile
        # A run of modules, which become one piece of the plain file.
        private record Region, from : Int64, to : Int64, kinds : {Encryption::Kind, Encryption::Kind}, group : Int32, column : Int32

        # Most bytes of a footer.
        private MAX_FOOTER = 64 * 1024 * 1024

        getter size : Int64
        @regions = [] of Region
        @tail : Bytes
        # What the additional data of every part begins with
        @identity : Bytes?
        @ctr : Bool

        def initialize(@store : ::ObjectStore, @path : String, @key : EncryptionKey, @cache : RegionCache)
          @size = @store.head_size(@path)
          Encryption.corrupt("it has only #{@size} bytes") if @size < 12
          tail = @store.get_range(@path, Math.max(@size - 8192, 0_i64), 8192_i64)
          unless tail.size >= 8 && tail[-4, 4] == Encryption::MAGIC
            Encryption.corrupt("it does not end like one")
          end
          length = IO::ByteFormat::LittleEndian.decode(UInt32, tail[-8, 4]).to_i64
          Encryption.corrupt("its footer has #{length} bytes") if length > @size - 12 || length > MAX_FOOTER
          footer = length + 8 <= tail.size ? tail[(tail.size - 8 - length).to_i32, length.to_i32] : @store.get_range(@path, @size - 8 - length, length)
          Encryption.corrupt("it changed while it was read") unless footer.size == length
          algorithm, used = algorithm(footer)
          @identity = algorithm.aad_file_unique.try { |unique| (algorithm.aad_prefix || Bytes.empty) + unique }
          @ctr = algorithm.pages_with_ctr
          plain = Bytes.new(footer.size)
          _, size = Encryption.with_cipher(@key, @identity) { |cipher| Encryption.open(footer[used..], cipher, :footer, 0, plain) }
          plain = plain[0, size]
          groups = Chunks.parse(plain)
          collect(groups, @size - 8 - length)
          # Page indexes have positions in the encrypted file.
          plain = Encryption.edit(plain, groups.flat_map(&.chunks).map { |chunk| {chunk.indexes_span, nil}.as(Encryption::FooterEdit) })
          io = IO::Memory.new(plain.size + 8)
          io.write(plain)
          io.write_bytes(plain.size.to_u32, IO::ByteFormat::LittleEndian)
          io << "PAR1"
          @tail = io.to_slice
        end

        # Returns how the file is encrypted, and how many bytes of the footer say so.
        private def algorithm(footer : Bytes) : {Arrow::Parquet::EncryptionAlgorithm, Int32}
          io = IO::Memory.new(footer, writable: false)
          reader = Arrow::Parquet::Thrift::Reader.new(io)
          algorithm = nil
          reader.read_struct do |field, type|
            next reader.skip(type) unless field == 1 && type == Arrow::Parquet::Thrift::STRUCT
            algorithm = Arrow::Parquet::EncryptionAlgorithm.read_thrift(reader)
          end
          Encryption.corrupt("it does not say how it is encrypted") unless algorithm
          if algorithm.supply_aad_prefix
            raise Arrow::UnsupportedError.new("An encrypted Parquet file needs an AAD prefix, which a DuckLake catalog does not have")
          end
          {algorithm, io.pos.to_i32}
        rescue ex : IO::EOFError | OverflowError | ArgumentError | IndexError
          raise DuckLakeError.new("Corrupt encrypted Parquet file: #{ex.message}", cause: ex)
        end

        private def collect(groups : Array(Chunks::Group), limit : Int64) : Nil
          pages = {Encryption::Kind::DataPageHeader, Encryption::Kind::DataPage}
          dictionaries = {Encryption::Kind::DictionaryPageHeader, Encryption::Kind::DictionaryPage}
          groups.each_with_index do |group, g|
            group.chunks.each_with_index do |chunk, c|
              raise Arrow::UnsupportedError.new("Columns of an encrypted Parquet file have keys of their own, which a DuckLake catalog does not have") if chunk.own_key?
              next if chunk.size == 0
              chunk.dictionary.try { |from| @regions << Region.new(from, chunk.data, dictionaries, g, c) }
              @regions << Region.new(chunk.data, chunk.end, pages, g, c)
            end
          end
          blooms = [] of Region
          kinds = {Encryption::Kind::BloomFilterHeader, Encryption::Kind::BloomFilterBitset}
          starts = groups.flat_map(&.chunks).flat_map { |chunk| [chunk.first, chunk.bloom].compact }.sort!
          groups.each_with_index do |group, g|
            group.chunks.each_with_index do |chunk, c|
              next unless from = chunk.bloom
              size = chunk.bloom_size
              to = size && size > 0 ? from &+ size : (starts.bsearch { |start| start > from } || limit)
              blooms << Region.new(from, to, kinds, g, c)
            end
          end
          @regions.concat(blooms)
          @regions.sort_by!(&.from)
          position = 4_i64
          @regions.each do |region|
            unless position <= region.from <= region.to <= limit
              Encryption.corrupt("its columns are at impossible positions")
            end
            position = region.to
          end
        end

        # Returns `length` bytes of the plain file from `offset` on, or fewer at its end.
        def read(offset : Int64, length : Int64) : Bytes
          offset = Math.max(offset, 0_i64)
          length = Math.min(length, @size - offset)
          return Bytes.empty if length <= 0
          raise DuckLakeError.new("Cannot read #{length} bytes of a Parquet file at once") if length > Int32::MAX
          limit = offset + length
          index = @regions.bsearch_index { |region| region.to > offset } || @regions.size
          if (region = @regions[index]?) && region.from <= offset && limit <= region.to
            bytes = contents(region)
            start = offset - region.from
            return bytes[start.to_i32, length.to_i32] if start + length <= bytes.size
          end
          result = Bytes.new(length.to_i32)
          copy("PAR1".to_slice, 0_i64, result, offset)
          while (region = @regions[index]?) && region.from < limit
            copy(contents(region), region.from, result, offset)
            index += 1
          end
          copy(@tail, @size - @tail.size, result, offset)
          result
        end

        # Copies what `source`, which is at `position` of the file, has of the part at `offset`.
        private def copy(source : Bytes, position : Int64, target : Bytes, offset : Int64) : Nil
          from = Math.max(position, offset)
          to = Math.min(position + source.size, offset + target.size)
          return if from >= to
          source[(from - position).to_i32, (to - from).to_i32].copy_to(target + (from - offset).to_i32)
        end

        private def contents(region : Region) : Bytes
          @cache.fetch({@path, region.from}) { decrypt(region) }
        end

        private def decrypt(region : Region) : Bytes
          size = region.to - region.from
          Encryption.corrupt("a column has #{size} bytes") if size > Int32::MAX
          source = @store.get_range(@path, region.from, size)
          Encryption.corrupt("it changed while it was read") unless source.size == size
          Encryption.with_cipher(@key, @identity, @ctr, region.group, region.column) { |cipher| decrypt(source, cipher, region.kinds) }
        end

        private def decrypt(source : Bytes, cipher : Encryption::Cipher, kinds : {Encryption::Kind, Encryption::Kind}) : Bytes
          target = Bytes.new(source.size)
          read = written = page = 0
          while read < source.size
            start = written
            size = 0
            kinds.each do |kind|
              used, count = Encryption.open(source + read, cipher, kind, page, target + written)
              read += used
              written += count
              size = count
            end
            written = start + sized(target[start, written - start], size) if kinds[1].page?
            page += 1
          end
          target[0, written]
        end

        # Makes the header of `page` say that its contents have `size` bytes, and returns the size of
        # both. DuckDB leaves the size as it was before encryption, but others give that of the module.
        private def sized(page : Bytes, size : Int32) : Int32
          io = IO::Memory.new(page, writable: false)
          reader = Arrow::Parquet::Thrift::Reader.new(io)
          span = nil
          reader.read_struct do |field, type|
            from = io.pos.to_i32
            if field == 3 && type == Arrow::Parquet::Thrift::I32
              span = from...io.pos.to_i32 unless reader.read_i32 == size
            else
              reader.skip(type)
            end
          end
          return page.size unless span
          header = Encryption.edit(page[0, page.size - size], [{span, size.to_i64}] of Encryption::FooterEdit)
          Encryption.corrupt("a page of #{size} bytes with another size") if header.size + size > page.size
          contents = page[page.size - size, size]
          contents.move_to(page[header.size, size])
          header.copy_to(page)
          header.size + size
        rescue ex : IO::EOFError | OverflowError | ArgumentError | IndexError
          raise DuckLakeError.new("Corrupt encrypted Parquet file: #{ex.message}", cause: ex)
        end
      end

      # :nodoc:
      #
      # Column chunks that were decrypted lately.
      class RegionCache
        LIMIT = 64_i64 * 1024 * 1024

        @lock = Sync::Mutex.new
        @entries = {} of {String, Int64} => Bytes
        @size = 0_i64

        def initialize(@limit : Int64 = LIMIT)
        end

        def fetch(key : {String, Int64}, & : -> Bytes) : Bytes
          found = @lock.synchronize do
            # the least recently used comes first
            @entries.delete(key).try { |bytes| @entries[key] = bytes }
          end
          return found if found
          bytes = yield
          @lock.synchronize do
            unless @entries.has_key?(key)
              @entries[key] = bytes
              @size += bytes.size
            end
            while @size > @limit
              @size -= (@entries.shift? || break)[1].size
            end
          end
          bytes
        end
      end

      # :nodoc:
      #
      # Reads encrypted files, whose keys it knows, as plain ones. Other files are as they are.
      class DecryptingStore
        include ::ObjectStore

        # Most files whose footers are kept.
        private MAX_FILES = 4096

        @lock = Sync::Mutex.new
        @keys = {} of String => EncryptionKey
        @files = {} of String => DecryptedFile
        @cache = RegionCache.new

        def initialize(@inner : ::ObjectStore)
        end

        # Remembers the key of the file at `path`.
        def add(path : String, key : EncryptionKey) : Nil
          @lock.synchronize { @keys[path] = key }
        end

        # Forgets the key of a file that is about to be deleted. Those of all others stay, since any of
        # them can still be read, for as long as the catalog is open.
        def forget(path : String) : Nil
          @lock.synchronize do
            @keys.delete(path)
            @files.delete(path)
          end
        end

        # Files whose key is known.
        def keys : Int32
          @lock.synchronize { @keys.size }
        end

        private def file?(path : String) : DecryptedFile?
          key, file = @lock.synchronize { {@keys[path]?, @files[path]?} }
          return file if key.nil? || file
          file = DecryptedFile.new(@inner, path, key, @cache)
          @lock.synchronize do
            @files.shift? if @files.size >= MAX_FILES
            @files[path] = file
          end
          file
        end

        def get(path : String) : Bytes
          file = file?(path)
          file ? file.read(0_i64, file.size) : @inner.get(path)
        end

        def get_range(path : String, offset : Int64, length : Int64) : Bytes
          file = file?(path)
          file ? file.read(offset, length) : @inner.get_range(path, offset, length)
        end

        def head_size(path : String) : Int64
          @inner.head_size(path)
        end

        def head(path : String) : ::ObjectStore::ObjectMeta
          @inner.head(path)
        end

        def open_read_io(path : String) : IO
          file = file?(path)
          file ? ::ObjectStore::RangeReadIO.new(self, path, file.size) : @inner.open_read_io(path)
        end

        def put(path : String, data : Bytes) : Nil
          @inner.put(path, data)
        end

        def list(prefix : String = "") : Array(String)
          @inner.list(prefix)
        end

        def exists?(path : String) : Bool
          @inner.exists?(path)
        end

        def delete(path : String) : Nil
          @inner.delete(path)
        end
      end
    end
  end
end
