module Arrow
  module DuckLake
    module SQL
      # What a commit did, as recorded in `ducklake_snapshot_changes.changes_made`.
      class Changes
        ID_KINDS = {
          "dropped_schema", "dropped_table", "dropped_view", "dropped_scalar_macro", "dropped_table_macro",
          "inserted_into_table", "deleted_from_table", "altered_table", "altered_view", "compacted_table",
          "merge_adjacent", "rewrite_delete", "inlined_insert", "inlined_delete", "inline_flush",
        }
        NAME_KINDS = {"created_schema", "created_table", "created_view", "created_scalar_macro", "created_table_macro"}

        @ids = Hash(String, Set(Int64)).new
        @names = Hash(String, Set(Array(String))).new

        # Adds a change to the object with identifier `id`.
        def add(kind : String, id : Int64) : Nil
          (@ids[kind] ||= Set(Int64).new) << id
        end

        # Adds the creation of the object with the qualified name `path`, such as `["main", "events"]`.
        def add(kind : String, path : Array(String)) : Nil
          (@names[kind] ||= Set(Array(String)).new) << path
        end

        # :nodoc:
        #
        # Forgets all changes to the object with identifier `id`.
        def remove(id : Int64) : Nil
          @ids.each_value(&.delete(id))
          @ids.reject! { |_, ids| ids.empty? }
        end

        # Returns `true` if a change of `kind` to `id` was recorded.
        def includes?(kind : String, id : Int64) : Bool
          @ids[kind]?.try(&.includes?(id)) || false
        end

        # Qualified names of the objects created by `kind`.
        def created(kind : String) : Array(Array(String))
          @names[kind]?.try(&.to_a) || [] of Array(String)
        end

        # Identifiers changed by `kind`.
        def ids(kind : String) : Set(Int64)
          @ids[kind]? || Set(Int64).new
        end

        def empty? : Bool
          @ids.empty? && @names.empty?
        end

        def to_s(io : IO) : Nil
          first = true
          separate = -> { first ? (first = false) : (io << ',') }
          {"dropped_schema", "dropped_table", "dropped_view"}.each { |kind| ids(kind).each { |id| separate.call; io << kind << ':' << id } }
          NAME_KINDS.each do |kind|
            created(kind).each do |path|
              separate.call
              io << kind << ':'
              path.join(io, '.') { |name| io << SQL.quote(name) }
            end
          end
          ID_KINDS.each do |kind|
            next if kind.in?("dropped_schema", "dropped_table", "dropped_view")
            ids(kind).each { |id| separate.call; io << kind << ':' << id }
          end
        end

        # Adds the changes in `text`. Raises `Arrow::UnsupportedError` for unknown kinds, since
        # they could conflict with anything.
        def parse(text : String) : self
          reader = Char::Reader.new(text)
          while reader.has_next?
            kind = String.build do |io|
              while reader.has_next? && reader.current_char != ':'
                io << reader.current_char
                reader.next_char
              end
            end
            malformed(text) unless reader.has_next?
            reader.next_char
            parts = [parse_part(reader, text)]
            reader = parts[-1][1]
            while reader.has_next? && reader.current_char == '.'
              reader.next_char
              parts << parse_part(reader, text)
              reader = parts[-1][1]
            end
            add_parsed(kind, parts.map(&.[0]), text)
            if reader.has_next?
              malformed(text) unless reader.current_char == ','
              reader.next_char
            end
          end
          self
        end

        private def add_parsed(kind : String, parts : Array(String), text : String) : Nil
          kind = "inline_flush" if kind == "flushed_inlined"
          if ID_KINDS.includes?(kind)
            add(kind, parts[0].to_i64? || malformed(text))
          elsif NAME_KINDS.includes?(kind)
            add(kind, parts)
          else
            raise Arrow::UnsupportedError.new("Unknown DuckLake change #{kind.inspect}")
          end
        end

        private def parse_part(reader : Char::Reader, text : String) : {String, Char::Reader}
          value = String.build do |io|
            if reader.has_next? && reader.current_char == '"'
              reader.next_char
              loop do
                malformed(text) unless reader.has_next?
                char = reader.current_char
                reader.next_char
                if char == '"'
                  break unless reader.has_next? && reader.current_char == '"'
                  reader.next_char
                end
                io << char
              end
            else
              while reader.has_next? && !reader.current_char.in?(',', '.')
                io << reader.current_char
                reader.next_char
              end
            end
          end
          {value, reader}
        end

        private def malformed(text : String) : NoReturn
          raise DuckLakeError.new("Corrupt DuckLake catalog: invalid changes #{text.inspect}")
        end
      end

      # What a commit relies on: changes by others since its base snapshot that touch the same
      # things make it fail with a `ConflictError`, by the rules of DuckDB's extension.
      class Claims
        private DELETES = {"deleted_from_table", "inlined_delete"}
        private INSERTS = {"inserted_into_table", "inlined_insert"}

        @tables = [] of {Int64, String, String}
        @files = Set({Int64, Int64}).new

        # Rows were added to the table. With `reads`, they depend on what the table contained.
        def append(table_id : Int64, reads : Bool = false) : self
          against(table_id, "insert into", "dropped_table", "altered_table")
          against(table_id, "insert into", *DELETES) if reads
          self
        end

        # Rows of the table were deleted, or looked for.
        def delete(table_id : Int64) : self
          against(table_id, "delete from", "dropped_table", "altered_table", *INSERTS)
        end

        # Inlined rows of the table were deleted.
        def delete_inlined(table_id : Int64) : self
          against(table_id, "delete from", "inlined_delete", "inline_flush")
        end

        # The inlined rows of the table move to files.
        def flush(table_id : Int64) : self
          against(table_id, "flush", "dropped_table", "altered_table", "inlined_delete", "inline_flush")
        end

        # Files of the table are replaced by others with the same rows.
        def compact(table_id : Int64) : self
          against(table_id, "compact", "dropped_table")
        end

        # The rows of the table were checked against a new constraint.
        def constrain(table_id : Int64) : self
          against(table_id, "alter", "dropped_table", "altered_table", *INSERTS)
        end

        # The definition of the table changed.
        def alter(table_id : Int64) : self
          against(table_id, "alter", "dropped_table", "altered_table")
        end

        # The rows of this data file were read to delete some, or the file is replaced.
        def file(table_id : Int64, data_file_id : Int64) : self
          @files << {table_id, data_file_id}
          self
        end

        # Raises `ConflictError` if `changes`, made since `base`, conflict.
        def check(conn : Connection, base : SnapshotInfo, changes : Changes) : Nil
          @tables.each do |table_id, action, kind|
            # others can have used the number that a new table got here for one of theirs
            next unless table_id < base.next_catalog_id && changes.includes?(kind, table_id)
            raise ConflictError.new("Conflict: cannot #{action} DuckLake table #{table_id}, another commit since snapshot #{base.snapshot_id} changed it (#{kind})")
          end
          @files.group_by(&.[0]).each { |table_id, files| check_files(conn, base, changes, table_id, files.map(&.[1])) }
        end

        private def against(table_id : Int64, action : String, *kinds) : self
          kinds.each { |kind| @tables << {table_id, action, kind} }
          self
        end

        private def check_files(conn : Connection, base : SnapshotInfo, changes : Changes, table_id : Int64, files : Array(Int64)) : Nil
          touched = {"deleted_from_table", "inlined_delete", "compacted_table", "merge_adjacent", "rewrite_delete", "inline_flush", "altered_table"}
          return unless touched.any? { |kind| changes.includes?(kind, table_id) }
          changed = Set(Int64).new
          conn.query("SELECT data_file_id FROM ducklake_delete_file WHERE table_id = ? AND (begin_snapshot > ? OR delete_file_id >= ? OR end_snapshot > ?)",
            [table_id, base.snapshot_id, base.next_file_id, base.snapshot_id] of Value).each { |row| changed << SQL.int(row[0]) }
          inlined = "ducklake_inlined_delete_#{table_id}"
          if conn.table_exists?(inlined)
            conn.query("SELECT DISTINCT file_id FROM #{inlined} WHERE begin_snapshot > ?", [base.snapshot_id] of Value).each { |row| changed << SQL.int(row[0]) }
          end
          current = Set(Int64).new
          SQL.each_list(files) do |list, _|
            conn.each("SELECT data_file_id FROM ducklake_data_file WHERE end_snapshot IS NULL AND data_file_id IN (#{list})", [] of Int64, "i") { |row| current << SQL.int(row[0]) }
          end
          files.each do |id|
            next if current.includes?(id) && !changed.includes?(id)
            raise ConflictError.new("Conflict: another commit since snapshot #{base.snapshot_id} deleted from or replaced data file #{id} of DuckLake table #{table_id}")
          end
        end
      end
    end
  end
end
