module Arrow
  module DuckLake
    module SQL
      # Deletion vectors: Roaring bitmaps of deleted row positions in Puffin files.
      #
      # A DuckLake deletion vector is either one bare `deletion-vector-v1` blob, or a Puffin file
      # with one cumulative blob per snapshot.
      module Puffin
        extend self

        private DV_MAGIC   = Bytes[0xd1, 0xd3, 0x39, 0x64]
        private FILE_MAGIC = "PFA1".to_slice
        private LE         = IO::ByteFormat::LittleEndian
        private BE         = IO::ByteFormat::BigEndian

        # Encodes sorted, distinct `positions` with the snapshot that deleted each. The file has the
        # positions deleted up to each snapshot, as DuckDB writes it.
        def write(positions : Array(Int64), snapshots : Array(Int64), data_file : String) : Bytes
          io = IO::Memory.new
          io.write(FILE_MAGIC)
          blobs = snapshots.uniq.sort!.map do |snapshot|
            deleted = positions.each_with_index.select { |_, i| snapshots[i] <= snapshot }.map(&.[0]).to_a
            offset = io.pos
            io.write(write(deleted))
            {snapshot: snapshot, offset: offset, length: io.pos - offset, count: deleted.size}
          end
          io.write(FILE_MAGIC)
          start = io.pos
          JSON.build(io) do |json|
            json.object do
              json.field "blobs" do
                json.array do
                  blobs.each do |blob|
                    json.object do
                      json.field "type", "deletion-vector-v1"
                      json.field("fields") { json.array { } }
                      json.field "snapshot-id", -1
                      json.field "sequence-number", -1
                      json.field "offset", blob[:offset]
                      json.field "length", blob[:length]
                      json.field "properties", {"referenced-data-file" => data_file, "cardinality" => blob[:count].to_s, "ducklake-snapshot-id" => blob[:snapshot].to_s}
                    end
                  end
                end
              end
              json.field "properties", {"created-by" => "arrow-ducklake"}
            end
          end
          io.write_bytes((io.pos - start).to_i32, LE)
          io.write_bytes(0_u32, LE)
          io.write(FILE_MAGIC)
          io.to_slice
        end

        # Encodes sorted, distinct `positions` as a bare deletion vector.
        def write(positions : Array(Int64)) : Bytes
          body = IO::Memory.new
          body.write(DV_MAGIC)
          groups = positions.chunk_while { |a, b| a >> 32 == b >> 32 }.to_a
          body.write_bytes(groups.size.to_u64, LE)
          groups.each do |group|
            body.write_bytes((group[0] >> 32).to_u32, LE)
            write_roaring(body, group)
          end
          io = IO::Memory.new
          io.write_bytes(body.size.to_u32, BE)
          io.write(body.to_slice)
          io.write_bytes(Digest::CRC32.checksum(body.to_slice), BE)
          io.to_slice
        end

        # Reads the deleted positions below `rows`, each with the first snapshot that deleted it
        # if the file records that.
        def read(file : Bytes, rows : Int64) : Array({Int64, Int64?})
          if file.size >= 4 && file[0, 4] == FILE_MAGIC
            read_container(file, rows)
          else
            read_vector(file, rows).map { |position| {position, nil.as(Int64?)} }
          end
        rescue ex : Arrow::Error
          raise ex
        rescue ex : Exception # JSON::Any raises plain exceptions for unexpected types
          raise DuckLakeError.new("Corrupt deletion vector: #{ex.message}", cause: ex)
        end

        # Returns `true` if the file has the deletes of several snapshots.
        def dated?(file : Bytes) : Bool
          file.size >= 4 && file[0, 4] == FILE_MAGIC && footer(file)[0].size > 1
        rescue ex : Arrow::Error
          raise ex
        rescue ex : Exception
          raise DuckLakeError.new("Corrupt deletion vector: #{ex.message}", cause: ex)
        end

        # Returns the descriptions of the deletion vectors in a file, and where they end.
        private def footer(file : Bytes) : {Array(JSON::Any), Int32}
          corrupt("it is truncated") if file.size < 20 || file[-4, 4] != FILE_MAGIC
          flags = LE.decode(UInt32, file[-8, 4])
          raise Arrow::UnsupportedError.new("Compressed Puffin footers are not supported") unless flags == 0
          length = LE.decode(Int32, file[-12, 4])
          start = file.size - 12 - length - 4
          corrupt("its footer is invalid") unless length >= 0 && start >= 4 && file[start, 4] == FILE_MAGIC
          blobs = JSON.parse(String.new(file[start + 4, length]))["blobs"].as_a.select { |blob| blob["type"].as_s == "deletion-vector-v1" }
          corrupt("it has no deletion vector") if blobs.empty?
          {blobs, start}
        end

        private def read_container(file : Bytes, rows : Int64) : Array({Int64, Int64?})
          blobs, start = footer(file)
          raise Arrow::UnsupportedError.new("Compressed deletion vectors are not supported") if blobs.any?(&.["compression-codec"]?.try(&.as_s?))
          snapshots = blobs.map { |blob| blob.dig?("properties", "ducklake-snapshot-id").try(&.as_s.to_i64) }
          corrupt("only some of its vectors have a snapshot") if snapshots.any?(Nil) && (snapshots.any? || blobs.size > 1)
          corrupt("its vectors overlap") if blobs.sum(&.["length"].as_i64) > file.size
          first = {} of Int64 => Int64?
          blobs.zip(snapshots).sort_by { |_, snapshot| snapshot || 0_i64 }.each do |blob, snapshot|
            offset, size = blob["offset"].as_i64, blob["length"].as_i64
            corrupt("a vector is outside of the file") unless offset >= 4 && size >= 0 && offset <= start - size
            positions = read_vector(file[offset.to_i, size.to_i], rows)
            positions.each { |position| first[position] = snapshot unless first.has_key?(position) }
          end
          first.to_a.sort_by!(&.[0])
        end

        private def read_vector(blob : Bytes, rows : Int64) : Array(Int64)
          corrupt("it is truncated") if blob.size < 20
          length = BE.decode(UInt32, blob[0, 4]).to_i64
          corrupt("its length is wrong") unless length == blob.size - 8
          body = blob[4, length.to_i]
          corrupt("its magic number is wrong") unless body[0, 4] == DV_MAGIC
          corrupt("its checksum is wrong") unless Digest::CRC32.checksum(body) == BE.decode(UInt32, blob[-4, 4])
          io = IO::Memory.new(body[4..], writable: false)
          result = [] of Int64
          last = -1_i64
          io.read_bytes(UInt64, LE).times do
            key = io.read_bytes(UInt32, LE).to_i64
            corrupt("its keys are not sorted") unless key > last && key <= Int32::MAX
            last = key
            read_roaring(io, key << 32, rows, result)
          end
          corrupt("it has trailing bytes") unless io.pos == io.size
          result
        end

        private NO_RUNS      = 12_346_u32
        private RUNS         = 12_347_u32
        private ARRAY_LIMIT  =       4096
        private BITMAP_BYTES =       8192

        private def write_roaring(io : IO, positions : Array(Int64)) : Nil
          containers = positions.map { |position| (position & 0xffff_ffff).to_u32 }.chunk_while { |a, b| a >> 16 == b >> 16 }.to_a
          io.write_bytes(NO_RUNS, LE)
          io.write_bytes(containers.size.to_u32, LE)
          containers.each do |values|
            io.write_bytes((values[0] >> 16).to_u16, LE)
            io.write_bytes((values.size - 1).to_u16, LE)
          end
          offset = 8 + containers.size * 8
          containers.each do |values|
            io.write_bytes(offset.to_u32, LE)
            offset += values.size <= ARRAY_LIMIT ? values.size * 2 : BITMAP_BYTES
          end
          containers.each do |values|
            if values.size <= ARRAY_LIMIT
              values.each { |value| io.write_bytes((value & 0xffff).to_u16, LE) }
            else
              bitmap = Bytes.new(BITMAP_BYTES)
              values.each { |value| bitmap[(value & 0xffff) >> 3] |= 1_u8 << (value & 7) }
              io.write(bitmap)
            end
          end
        end

        private def read_roaring(io : IO, base : Int64, rows : Int64, result : Array(Int64)) : Nil
          cookie = io.read_bytes(UInt32, LE)
          runs : Bytes? = nil
          if cookie == NO_RUNS
            count = io.read_bytes(UInt32, LE).to_i64
          elsif cookie & 0xffff == RUNS
            count = (cookie >> 16).to_i64 + 1
            runs = Bytes.new((count.to_i + 7) // 8)
            io.read_fully(runs)
          else
            corrupt("its bitmap has an unknown format")
          end
          corrupt("its bitmap has too many containers") if count > 65_536
          headers = Array({UInt16, Int32}).new(count.to_i) { {io.read_bytes(UInt16, LE), io.read_bytes(UInt16, LE).to_i32 + 1} }
          io.skip(count * 4) if runs.nil? || count >= 4
          last = result.last? || -1_i64
          add = ->(position : Int64) do
            corrupt("its positions are not sorted") unless position > last
            corrupt("position #{position} is not in the data file") unless position < rows
            last = position
            result << position
            nil
          end
          headers.each_with_index do |(key, cardinality), i|
            high = base + (key.to_i64 << 16)
            if runs && runs[i >> 3].bit(i & 7) == 1
              io.read_bytes(UInt16, LE).times do
                first = io.read_bytes(UInt16, LE).to_i64
                length = io.read_bytes(UInt16, LE).to_i64
                corrupt("a run is too long") if first + length > 0xffff
                (first..first + length).each { |value| add.call(high + value) }
              end
            elsif cardinality <= ARRAY_LIMIT
              cardinality.times { add.call(high + io.read_bytes(UInt16, LE)) }
            else
              bitmap = Bytes.new(BITMAP_BYTES)
              io.read_fully(bitmap)
              bitmap.each_with_index do |byte, index|
                next if byte == 0
                8.times { |bit| add.call(high + index * 8 + bit) if byte.bit(bit) == 1 }
              end
            end
          end
        end

        private def corrupt(reason : String) : NoReturn
          raise DuckLakeError.new("Corrupt deletion vector: #{reason}")
        end
      end
    end
  end
end
