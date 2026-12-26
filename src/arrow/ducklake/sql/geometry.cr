module Arrow
  module DuckLake
    module SQL
      # :nodoc:
      #
      # Extent and kinds of geometries, which the catalog keeps instead of bounds.
      class GeometryStats
        private NAMES     = {"point", "linestring", "polygon", "multipoint", "multilinestring", "multipolygon", "geometrycollection"}
        private AXES      = {"x", "y", "z", "m"}
        private MAX_DEPTH = 32

        @min = StaticArray(Float64, 4).new(Float64::INFINITY)
        @max = StaticArray(Float64, 4).new(-Float64::INFINITY)
        @types = Set(String).new

        # Adds a geometry in the well-known binary format. Raises `Arrow::Error` if it is not valid.
        def add(wkb : Bytes) : Nil
          io = IO::Memory.new(wkb, writable: false)
          read(io, 0)
          raise Arrow::Error.new("Invalid geometry: #{wkb.size - io.pos} bytes follow it") unless io.pos == wkb.size
        rescue ex : IO::EOFError
          raise Arrow::Error.new("Invalid geometry: it ends too early", cause: ex)
        end

        private def read(io : IO::Memory, depth : Int32) : Nil
          raise Arrow::Error.new("Invalid geometry: it has more than #{MAX_DEPTH} levels") if depth > MAX_DEPTH
          format = case order = io.read_byte
                   when 1   then IO::ByteFormat::LittleEndian
                   when 0   then IO::ByteFormat::BigEndian
                   when nil then raise IO::EOFError.new
                   else          raise Arrow::Error.new("Invalid geometry: byte order #{order}")
                   end
          code = io.read_bytes(UInt32, format)
          # the first form is that of ISO, the second that of PostGIS
          z = (code & 0xffff) // 1000 % 2 == 1 || code & 0x80000000_u32 != 0
          m = (code & 0xffff) // 1000 >= 2 || code & 0x40000000_u32 != 0
          io.read_bytes(UInt32, format) if code & 0x20000000_u32 != 0
          kind = (code & 0xffff) % 1000
          name = kind == 0 ? nil : NAMES[kind - 1]?
          raise Arrow::Error.new("Invalid geometry: unknown type #{code}") if name.nil? || (code & 0xffff) >= 4000
          @types << "#{name}#{"_" if z || m}#{"z" if z}#{"m" if m}" if depth == 0
          case kind
          when 1 then point(io, format, z, m)
          when 2 then points(io, format, z, m)
          when 3 then count(io, format).times { points(io, format, z, m) }
          else        count(io, format).times { read(io, depth + 1) }
          end
        end

        # Every part takes at least four bytes, so that a count cannot promise more than there is.
        private def count(io : IO::Memory, format : IO::ByteFormat) : UInt32
          count = io.read_bytes(UInt32, format)
          raise IO::EOFError.new if count.to_i64 * 4 > io.size - io.pos
          count
        end

        private def points(io : IO::Memory, format : IO::ByteFormat, z : Bool, m : Bool) : Nil
          count(io, format).times { point(io, format, z, m) }
        end

        private def point(io : IO::Memory, format : IO::ByteFormat, z : Bool, m : Bool) : Nil
          widen(0, io.read_bytes(Float64, format))
          widen(1, io.read_bytes(Float64, format))
          widen(2, io.read_bytes(Float64, format)) if z
          widen(3, io.read_bytes(Float64, format)) if m
        end

        # Empty points have NaN coordinates.
        private def widen(axis : Int32, value : Float64) : Nil
          return if value.nan?
          @min[axis] = value if value < @min[axis]
          @max[axis] = value if value > @max[axis]
        end

        def to_s(io : IO) : Nil
          JSON.build(io) do |json|
            json.object do
              json.field("bbox") do
                json.object do
                  AXES.each_with_index do |axis, i|
                    json.field("#{axis}min") { bound(json, @min[i]) }
                    json.field("#{axis}max") { bound(json, @max[i]) }
                  end
                end
              end
              json.field("types") { json.array { @types.to_a.sort!.each { |type| json.string(type) } } }
            end
          end
        end

        private def bound(json : JSON::Builder, value : Float64) : Nil
          value.infinite? ? json.null : json.number(value)
        end

        # Combines what two geometry columns have, or returns `nil` if one of them does not say.
        def self.merge(a : String?, b : String?) : String?
          return unless a && b
          result = new
          return unless result.add_stats(a) && result.add_stats(b)
          result.to_s
        end

        protected def add_stats(text : String) : Bool
          json = JSON.parse(text).as_h
          bbox = json["bbox"].as_h
          AXES.each_with_index do |axis, i|
            { {"min", -1}, {"max", 1} }.each do |suffix, _|
              value = bbox["#{axis}#{suffix}"]?.try(&.raw)
              case value
              when Float64, Int64 then widen(i, value.to_f64)
              when Nil
              else return false
              end
            end
          end
          json["types"].as_a.each { |type| @types << type.as_s }
          true
        rescue JSON::ParseException | TypeCastError | KeyError
          false
        end
      end
    end
  end
end
