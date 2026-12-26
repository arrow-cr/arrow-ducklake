module Arrow
  module DuckLake
    module SQL
      # :nodoc:
      #
      # Reads what happened to the rows of a table between two snapshots.
      class ChangeFeed
        # A change of the row at `position` of a file or an inlined data table.
        private record Event, position : Int64, snapshot : Int64, row_id : Int64, insert : Bool

        KINDS = {insert: "insert", delete: "delete", update_old: "update_preimage", update_new: "update_postimage"}

        # Rows from one place with their events, and the stream to read them.
        private record Source, events : Array(Event), open : Proc(Arrow::BatchStream)

        getter schema : Arrow::Schema
        @state : TableState
        @rewrites : Set(Int64)
        @inlined : Array(InlinedRows)

        def initialize(@catalog : Catalog, table_id : Int64, @first : Int64, @last : Int64, @pool : Arrow::MemoryPool, @inserts : Bool, @deletes : Bool)
          @files = [] of DataFileInfo
          @delete_files = {} of Int64 => Array(DeleteFileInfo)
          @inlined_deletes = {} of Int64 => Array({Int64, Int64})
          @state, @rewrites, @inlined, maps = @catalog.backend.read do |conn|
            state = TableState.load(conn, @catalog.storage, @catalog.snapshot(conn, @last), table_id) || raise NotFoundError.new("DuckLake table #{table_id} does not exist at snapshot #{@last}")
            load_files(conn, state)
            {state, rewrites(conn, table_id), load_inlined(conn, table_id), FileReader.maps(conn, @files)}
          end
          @reader = FileReader.new(@catalog, @state, @files, maps)
          fields = [Arrow::Field.new("snapshot_id", Arrow::DataType.int64), Arrow::Field.new("rowid", Arrow::DataType.int64), Arrow::Field.new("change_type", Arrow::DataType.utf8_view)]
          @schema = Arrow::Schema.new(fields + @state.columns.map(&.arrow_field.with_nullable(true)))
        end

        private def load_files(conn : Connection, state : TableState) : Nil
          id = state.info.table_id
          conn.query("SELECT #{FileSet::DATA_FILE_COLUMNS} FROM ducklake_data_file WHERE table_id = ? AND begin_snapshot <= ? AND (end_snapshot IS NULL OR end_snapshot >= ?) ORDER BY data_file_id", [id, @last, @first] of Value).each do |row|
            @files << FileSet.data_file(row, @catalog.storage, state.info.path)
          end
          conn.query("SELECT #{FileSet::DELETE_FILE_COLUMNS} FROM ducklake_delete_file WHERE table_id = ? AND begin_snapshot <= ?", [id, @last] of Value).each do |row|
            file = FileSet.delete_file(row, @catalog.storage, state.info.path)
            (@delete_files[file.data_file_id] ||= [] of DeleteFileInfo) << file
          end
          name = "ducklake_inlined_delete_#{id}"
          return unless conn.table_exists?(name)
          conn.query("SELECT file_id, row_id, begin_snapshot FROM #{name} WHERE begin_snapshot <= ?", [@last] of Value).each do |row|
            (@inlined_deletes[SQL.int(row[0])] ||= [] of {Int64, Int64}) << {SQL.int(row[1]), SQL.int(row[2])}
          end
        end

        private def load_inlined(conn : Connection, table_id : Int64) : Array(InlinedRows)
          _, first, last = @catalog.inlined_columns
          @catalog.inlined_tables(conn, table_id).map do |table|
            @catalog.query_inlined(conn, table, "(#{first} >= ? AND #{first} <= ?) OR (#{last} >= ? AND #{last} <= ?)", [@first, @last, @first, @last] of Value)
          end
        end

        # Snapshots that wrote the remaining rows of files to other files.
        private def rewrites(conn : Connection, table_id : Int64) : Set(Int64)
          conn.query("SELECT snapshot_id, changes_made FROM ducklake_snapshot_changes WHERE snapshot_id <= ? AND changes_made LIKE '%rewrite_delete:%'", [@last] of Value)
            .select { |row| Changes.new.parse(SQL.str(row[1])).includes?("rewrite_delete", table_id) }.map { |row| SQL.int(row[0]) }.to_set
        end

        def open : Arrow::BatchStream
          sources = [] of Source
          @files.each do |file|
            events = events(file)
            sources << Source.new(events, -> { @reader.open(file, @state.columns, @pool).as(Arrow::BatchStream) }) unless events.empty?
          end
          @inlined.each do |rows|
            events = [] of Event
            rows.rows.each_with_index do |row, i|
              add(events, i.to_i64, SQL.int(row[0]), SQL.int(row[1]), SQL.int?(row[2]))
            end
            sources << Source.new(events, -> { InlinedStream.new(rows, @state.columns, Arrow::Schema.new(@state.columns.map(&.arrow_field)), nil, @pool).as(Arrow::BatchStream) }) unless events.empty?
          end
          updates = updates(sources)
          parts = sources.map { |source| ->(_limit : Int64?) { Stream.new(source.open.call, @schema, selected(source.events, updates), @pool).as(Arrow::BatchStream) } }
          ChainStream.new(@schema, parts, nil, nil)
        end

        private def add(events : Array(Event), position : Int64, row_id : Int64, inserted : Int64, deleted : Int64?) : Nil
          # rows that were deleted at once were never visible
          return if inserted == deleted
          events << Event.new(position, deleted, row_id, false) if deleted && @first <= deleted <= @last
          events << Event.new(position, inserted, row_id, true) if @first <= inserted <= @last && !@rewrites.includes?(inserted)
        end

        # Determines when each row of a file came and went.
        private def events(file : DataFileInfo) : Array(Event)
          events = [] of Event
          ended = file.end_snapshot
          ended = nil if ended && (ended > @last || @rewrites.includes?(ended))
          deletes = @delete_files[file.data_file_id]? || [] of DeleteFileInfo
          inlined = @inlined_deletes[file.data_file_id]? || [] of {Int64, Int64}
          recent = (file.partial_max || file.begin_snapshot) >= @first && (file.partial_max || !@rewrites.includes?(file.begin_snapshot))
          changed = deletes.any? { |entry| (entry.partial_max || entry.begin_snapshot) >= @first || (entry.partial_max.nil? && FileReader.dated?(@catalog, entry)) } || inlined.any? { |_, snapshot| snapshot >= @first }
          return events unless recent || changed || ended
          deleted = inlined.to_h
          deletes.each do |entry|
            @reader.read_deletes(entry, file.record_count, @pool).each do |position, snapshot|
              snapshot ||= entry.begin_snapshot
              known = deleted[position]?
              deleted[position] = snapshot if known.nil? || snapshot < known
            end
          end
          stream = @reader.open(file, [] of ColumnInfo, @pool, row_ids: true, snapshots: true)
          position = 0_i64
          begin
            while batch = stream.next_batch
              batch.physical_row_count.times do |i|
                at = position + i
                add(events, at, Scalars.get(batch[0], i).as(Int64), Scalars.get(batch[1], i).as(Int64), deleted[at]? || ended)
              end
              position += batch.physical_row_count
              batch.release
            end
          ensure
            stream.close
          end
          events
        end

        # Rows that a snapshot both deleted and inserted were updated.
        private def updates(sources : Array(Source)) : Set({Int64, Int64})
          inserted = Set({Int64, Int64}).new
          sources.each(&.events.each { |event| inserted << {event.snapshot, event.row_id} if event.insert })
          result = Set({Int64, Int64}).new
          sources.each(&.events.each { |event| result << {event.snapshot, event.row_id} if !event.insert && inserted.includes?({event.snapshot, event.row_id}) })
          result
        end

        private def selected(events : Array(Event), updates : Set({Int64, Int64})) : Array({Int64, Int64, Int64, String})
          events.compact_map do |event|
            next unless event.insert ? @inserts : @deletes
            updated = @inserts && @deletes && updates.includes?({event.snapshot, event.row_id})
            kind = event.insert ? (updated ? KINDS[:update_new] : KINDS[:insert]) : (updated ? KINDS[:update_old] : KINDS[:delete])
            {event.position, event.snapshot, event.row_id, kind}
          end
        end

        # :nodoc:
        #
        # Picks rows out of a stream, by position in order, and adds what happened to them.
        class Stream
          include Arrow::BatchStream

          getter schema : Arrow::Schema
          @position = 0_i64
          @cursor = 0

          def initialize(@inner : Arrow::BatchStream, @schema, @events : Array({Int64, Int64, Int64, String}), @pool : Arrow::MemoryPool)
          end

          def next_batch : Arrow::RecordBatch?
            while @cursor < @events.size && (batch = @inner.next_batch)
              begin
                start = @cursor
                limit = @position + batch.physical_row_count
                while @cursor < @events.size && @events[@cursor][0] < limit
                  @cursor += 1
                end
                rows = @events[start...@cursor]
                offset = @position
                @position = limit
                next if rows.empty?
                return build(batch, rows, offset)
              ensure
                batch.release
              end
            end
          end

          private def build(batch : Arrow::RecordBatch, rows : Array({Int64, Int64, Int64, String}), offset : Int64) : Arrow::RecordBatch
            taken = SQL.take(batch, rows.map { |row| (row[0] - offset).to_u32 }, @pool)
            columns = [] of Arrow::ColumnArray
            begin
              columns << Arrow::Int64Array.from_values(rows.map(&.[1]), pool: @pool)
              columns << Arrow::Int64Array.from_values(rows.map(&.[2]), pool: @pool)
              columns << ScalarBuilder.build(Arrow::DataType.utf8_view, rows.map(&.[3].as(Scalar)), @pool)
              taken.columns.each { |column| columns << column.retain.as(Arrow::ColumnArray) }
              Arrow::RecordBatch.new(@schema, columns, rows.size)
            rescue ex
              columns.each(&.release)
              raise ex
            ensure
              taken.release
            end
          end

          def close : Nil
            @inner.close
          end
        end
      end

      class Table
        # Returns the rows that the snapshots `from` to `to` inserted, updated or deleted, like
        # DuckDB's `ducklake_table_changes`. Both snapshots count.
        #
        # The columns are `snapshot_id`, `rowid`, `change_type` and those of the table at `to`. An
        # updated row comes twice, as `update_preimage` and `update_postimage`; other types are
        # `insert` and `delete`. The rows have no particular order.
        #
        # ```
        # table.change_stream(from: last_seen + 1).each_batch { |batch| replicate(batch) }
        # ```
        def change_stream(from : Int64, to : Int64? = nil, pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : Arrow::BatchStream
          feed(from, to, pool, true, true)
        end

        # Reads all batches of `#change_stream`. The caller must release each of them.
        def changes(from : Int64, to : Int64? = nil, pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : Array(Arrow::RecordBatch)
          change_stream(from, to, pool).collect_batches
        end

        # Reads the rows that the snapshots inserted, with new versions of updated rows.
        def insertions(from : Int64, to : Int64? = nil, pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : Array(Arrow::RecordBatch)
          feed(from, to, pool, true, false).collect_batches
        end

        # Reads the rows that the snapshots deleted, with old versions of updated rows.
        def deletions(from : Int64, to : Int64? = nil, pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : Array(Arrow::RecordBatch)
          feed(from, to, pool, false, true).collect_batches
        end

        private def feed(from : Int64, to : Int64?, pool : Arrow::MemoryPool, inserts : Bool, deletes : Bool) : Arrow::BatchStream
          to ||= effective_snapshot_id
          raise ArgumentError.new("Snapshot #{from} comes after #{to}") if from > to
          SQL.data_errors { ChangeFeed.new(@catalog, @table_id, from, to, pool, inserts, deletes).open }
        end
      end
    end
  end
end
