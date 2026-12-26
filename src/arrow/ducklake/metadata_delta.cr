module Arrow
  module DuckLake
    # :nodoc:
    #
    # Differences between two versions of a `MetadataState`, so that a commit does not have to
    # write all of it again.
    #
    # Its JSON has the rows of all tables that were changed and added in the form of complete
    # states, `{"base":1,"removed":{...},"changed":{...},"added":{...}}`, for the fast parser.
    class MetadataDelta
      # Differences of one metadata table. Its rows are found by `metadata_key`.
      class Rows(T)
        # Keys of rows that are gone.
        getter removed : Array(Array(Int64))
        # Rows that replace the ones with the same keys.
        getter changed : Array(T)
        # Rows that come after all others.
        getter added : Array(T)

        def initialize(@removed = [] of Array(Int64), @changed = [] of T, @added = [] of T)
        end

        # Compares two versions of a table. New rows are expected at the end.
        def self.between(old : Array(T), new : Array(T)) : self
          rows = new([] of Array(Int64), [] of T, [] of T)
          return rows if old.same?(new)
          index = 0
          old.each do |row|
            candidate = new[index]?
            if candidate && candidate.metadata_key == row.metadata_key
              rows.changed << candidate unless candidate == row
              index += 1
            else
              rows.removed << row.metadata_key.to_a
            end
          end
          rows.added.concat(new[index..])
          rows
        end

        def empty? : Bool
          @removed.empty? && @changed.empty? && @added.empty?
        end

        def apply(rows : Array(T)) : Nil
          unless @removed.empty?
            gone = @removed.to_set
            rows.reject! { |row| gone.includes?(row.metadata_key.to_a) }
          end
          replace(rows, @changed)
          rows.concat(@added)
        end

        private def replace(rows : Array(T), changed : Array(T)) : Array(T)
          return changed if changed.empty?
          pending = changed.to_h { |row| {row.metadata_key, row} }
          rows.map! { |row| pending.delete(row.metadata_key) || row }
          pending.values
        end

        # Returns the differences of this, followed by `other`, as one.
        def followed_by(other : Rows(T)) : Rows(T)
          return other if empty?
          return self if other.empty?
          gone = other.removed.to_set
          added = @added.reject { |row| gone.includes?(row.metadata_key.to_a) }
          changed = @changed.reject { |row| gone.includes?(row.metadata_key.to_a) }
          kept = @added.map(&.metadata_key.to_a).to_set
          removed = @removed + other.removed.reject { |key| kept.includes?(key) }
          rest = replace(changed, replace(added, other.changed))
          Rows(T).new(removed, changed.concat(rest), added.concat(other.added))
        end
      end

      private PREFIX  = %({"base":)
      private CHANGED = %(,"changed":)
      private ADDED   = %(,"added":)

      # Returns `true` if a file has differences and not a complete state.
      def self.json?(raw : Bytes) : Bool
        raw[0, Math.min(raw.size, PREFIX.bytesize)] == PREFIX.to_slice
      end

      # Parses what `#to_json` writes.
      def self.parse(raw : Bytes) : self
        raise DuckLakeError.new("Invalid DuckLake metadata: malformed UTF-8") unless Unicode.valid?(raw)
        # Strings cannot have these, because their quotes are escaped.
        text = String.new(raw)
        first = text.byte_index(CHANGED)
        second = text.byte_index(ADDED)
        unless first && second && first < second && raw[-1] == '}'.ord
          raise DuckLakeError.new("Invalid DuckLake metadata: unknown differences")
        end
        head = JSON.parse("#{text.byte_slice(0, first)}}").as_h
        base = head["base"].as_i64
        removed = Hash(String, Array(Array(Int64))).from_json(head["removed"].to_json)
        changed = MetadataState.parse(raw[first + CHANGED.bytesize...second])
        added = MetadataState.parse(raw[second + ADDED.bytesize...-1])
        {% begin %}
          new(
            base,
            {% for name in %w(snapshots schemas tables columns data_files delete_files file_column_stats) %}
              Rows.new(removed[{{ name }}]? || [] of Array(Int64), changed.{{ name.id }}, added.{{ name.id }}),
            {% end %}
          )
        {% end %}
      rescue ex : JSON::Error | OverflowError | ArgumentError | KeyError | TypeCastError
        raise DuckLakeError.new("Invalid DuckLake metadata: #{ex.message}", cause: ex)
      end

      def to_json(io : IO) : Nil
        io << PREFIX << @base << %(,"removed":)
        {
          snapshots: @snapshots.removed, schemas: @schemas.removed, tables: @tables.removed, columns: @columns.removed,
          data_files: @data_files.removed, delete_files: @delete_files.removed, file_column_stats: @file_column_stats.removed,
        }.to_json(io)
        io << CHANGED
        changed.to_json(io)
        io << ADDED
        added.to_json(io)
        io << '}'
      end

      {% for kind in %w(added changed) %}
        private def {{ kind.id }} : MetadataState
          MetadataState.new(@snapshots.{{ kind.id }}, @schemas.{{ kind.id }}, @tables.{{ kind.id }}, @columns.{{ kind.id }},
            @data_files.{{ kind.id }}, @delete_files.{{ kind.id }}, @file_column_stats.{{ kind.id }})
        end
      {% end %}

      # Version of the metadata that these differences start from.
      getter base : Int64
      getter snapshots : Rows(Snapshot)
      getter schemas : Rows(SchemaRecord)
      getter tables : Rows(TableRecord)
      getter columns : Rows(ColumnRecord)
      getter data_files : Rows(DataFileRecord)
      getter delete_files : Rows(DeleteFileRecord)
      getter file_column_stats : Rows(FileColumnStats)

      def initialize(@base, @snapshots, @schemas, @tables, @columns, @data_files, @delete_files, @file_column_stats)
      end

      # Returns the differences between `old`, which is version `base`, and `new`.
      def self.between(base : Int64, old : MetadataState, new : MetadataState) : self
        new(
          base,
          Rows(Snapshot).between(old.snapshots, new.snapshots),
          Rows(SchemaRecord).between(old.schemas, new.schemas),
          Rows(TableRecord).between(old.tables, new.tables),
          Rows(ColumnRecord).between(old.columns, new.columns),
          Rows(DataFileRecord).between(old.data_files, new.data_files),
          Rows(DeleteFileRecord).between(old.delete_files, new.delete_files),
          Rows(FileColumnStats).between(old.file_column_stats, new.file_column_stats),
        )
      end

      # Returns the differences of this, followed by `other`, as one.
      def followed_by(other : MetadataDelta) : MetadataDelta
        MetadataDelta.new(
          @base,
          @snapshots.followed_by(other.snapshots),
          @schemas.followed_by(other.schemas),
          @tables.followed_by(other.tables),
          @columns.followed_by(other.columns),
          @data_files.followed_by(other.data_files),
          @delete_files.followed_by(other.delete_files),
          @file_column_stats.followed_by(other.file_column_stats),
        )
      end

      # Changes `state`, which is version `base`, into the later version.
      def apply(state : MetadataState) : Nil
        @snapshots.apply(state.snapshots)
        @schemas.apply(state.schemas)
        @tables.apply(state.tables)
        @columns.apply(state.columns)
        @data_files.apply(state.data_files)
        @delete_files.apply(state.delete_files)
        @file_column_stats.apply(state.file_column_stats)
      end
    end

    # :nodoc:
    #
    # Metadata versions that together give the state of the last one: a complete state and the
    # differences to later versions, oldest first.
    #
    # Version `v` starts from the version whose number is `v` without its lowest set bit, or is
    # complete if that is zero. So a version is found from at most 64 files, and `n` commits write
    # the state only about `log(n)` times over instead of `n` times.
    class MetadataChain
      record Entry, version : Int64, content : MetadataState | MetadataDelta

      getter entries : Array(Entry)

      def initialize(@entries = [] of Entry)
      end

      # Returns the version that `version` starts from.
      def self.base(version : Int64) : Int64
        version & (version - 1)
      end

      # Returns the versions that no version from `version` on needs, but the one before did.
      def self.superseded_by(version : Int64) : Array(Int64)
        result = [] of Int64
        return result if version <= 0
        version.trailing_zeros_count.times { |bit| result << version - (1_i64 << bit) }
        result.reject! { |old| old <= 0 }
      end

      # Returns a chain with `state` as version `version`, and what to write for it.
      # The last version of this chain has the state `previous`.
      def commit(version : Int64, previous : MetadataState, state : MetadataState) : {MetadataChain, MetadataState | MetadataDelta}
        base = MetadataChain.base(version)
        entries = @entries.dup
        delta = MetadataDelta.between(entries.last.version, previous, state)
        while base > 0 && (last = entries.last?) && last.version > base
          content = last.content
          break entries.clear if content.is_a?(MetadataState)
          delta = content.followed_by(delta)
          entries.pop
        end
        entries.clear if base == 0
        content = entries.empty? ? state : delta
        entries << Entry.new(version, content)
        {MetadataChain.new(entries), content}
      end

      # Returns the entries up to `version` if it is part of the chain.
      def prefix(version : Int64) : Array(Entry)?
        index = @entries.index { |entry| entry.version == version }
        index ? @entries[0..index] : nil
      end

      # Returns the state of the last version.
      def state : MetadataState
        first = @entries[0].content.as(MetadataState).deep_copy
        @entries.each(within: 1..) { |entry| entry.content.as(MetadataDelta).apply(first) }
        first
      end
    end
  end
end
