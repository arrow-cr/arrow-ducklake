module Arrow
  module DuckLake
    module SQL
      # What a change to rows did.
      record ChangeResult, snapshot_id : Int64, inserted : Int64, updated : Int64, deleted : Int64

      # Changes to the rows and definitions of tables that become visible together.
      #
      # The changes see the lake as it was when the transaction began, with the earlier changes of
      # the transaction, but not those that others commit meanwhile. Methods that change
      # definitions return the snapshot from the beginning, since the new one has no number yet.
      class Transaction
        include Definitions

        # A change of definitions, with the number of rows that each table had got before it.
        private record Step, run : Proc(Definer, Nil), pending : Hash(Int64, Int64)

        @editors = {} of Int64 => TableEditor
        @steps = [] of Step
        # Objects that the steps named, and the first identifier that they gave to a new one.
        @seen = [] of Int64
        @first_id = Int64::MAX

        # :nodoc:
        def initialize(@catalog : Catalog, @base : SnapshotInfo, @pool : Arrow::MemoryPool)
        end

        # Returns the table to change.
        def table(schema_name : String, table_name : String) : TableEditor
          return simulate { |c| editor(c, schema_name, table_name) } unless @steps.empty?
          id = @catalog.backend.read do |conn|
            @catalog.find_table(conn, @catalog.find_schema(conn, schema_name, @base.snapshot_id), table_name, @base.snapshot_id).table_id
          end
          editor(id)
        end

        private def editor(c : Commit, schema_name : String, table_name : String) : TableEditor
          id = @catalog.find_table(c.conn, @catalog.find_schema(c.conn, schema_name, c.snapshot_id), table_name, c.snapshot_id).table_id
          @editors[id]? || begin
            state = c.load(id).with_snapshot(@base)
            @editors[id] = TableEditor.new(@catalog, state, @catalog.settings(c.conn, state.info), @pool, nil)
          end
        end

        # :nodoc:
        def editor(table_id : Int64, options : Arrow::Parquet::WriterOptions? = nil) : TableEditor
          @editors[table_id] ||= @catalog.backend.read do |conn|
            state = TableState.load(conn, @catalog.storage, @base, table_id) || raise NotFoundError.new("DuckLake table #{table_id} does not exist")
            TableEditor.new(@catalog, state, @catalog.settings(conn, state.info), @pool, options)
          end
        end

        # Creates a schema, inside the schema `parent` if given.
        def create_schema(name : String, parent : String? = nil, if_not_exists : Bool = false) : Int64
          raise ArgumentError.new("A schema needs a name") if name.empty?
          uuid = UUID.v7.to_s
          define(&.create_schema(name, parent, if_not_exists, uuid))
        end

        # Creates a table with the columns of `schema`, see `Catalog#create_table`, and returns it.
        def create_table(
          schema_name : String,
          table_name : String,
          schema : Arrow::Schema,
          partition_by : Array(String) = [] of String,
          sort_by : Array(String | SortKey) | Array(String) | Array(SortKey) = [] of String,
          defaults : Hash(String, _) = {} of String => Scalar,
          comment : String? = nil,
          if_not_exists : Bool = false,
        ) : TableEditor
          columns = Definer.columns(table_name, schema, defaults)
          uuid = UUID.v7.to_s
          define(&.create_table(schema_name, table_name, columns, partition_by, sort_by, comment, if_not_exists, uuid))
          table(schema_name, table_name)
        end

        # Forbids null values in a column. Raises `Arrow::SchemaError` if it has some.
        def set_not_null(schema_name : String, table_name : String, name : String) : Int64
          table(schema_name, table_name).check_no_nulls(name)
          define(&.set_nullable(schema_name, table_name, name, false))
        end

        # Tries the change after the others, which tells whether it is possible and what it does.
        private def define(&step : Definer -> Nil) : Int64
          rows = @editors.to_h { |id, editor| {id >= @first_id ? @first_id - id - 1 : id, editor.change.added_rows} }
          @steps << Step.new(step, rows)
          begin
            simulate { |c| redefine(c) }
          rescue ex
            @steps.pop
            raise ex
          end
          @base.snapshot_id
        end

        # Runs the block on a catalog with the changes of definitions, which are undone after it.
        private def simulate(& : Commit -> T) : T forall T
          @catalog.simulate do |c|
            run(c)
            yield c
          end
        end

        private def run(c : Commit) : Nil
          c.compound = true
          begin
            @steps.each do |step|
              c.pending = step.pending
              step.run.call(Definer.new(c))
            end
          rescue ex : NotFoundError | AlreadyExistsError | ConflictError | Arrow::SchemaError | DuckLakeError | ArgumentError
            raise ex if c.latest.snapshot_id == @base.snapshot_id
            raise ConflictError.new("Conflict: another commit since snapshot #{@base.snapshot_id} changed what this transaction relies on: #{ex.message}", cause: ex)
          end
          first = c.latest.next_catalog_id
          known = @seen.map { |id| id >= @first_id ? id - @first_id + first : id }
          unless c.seen.first(known.size) == known && c.seen.none? { |id| @base.next_catalog_id <= id < first }
            raise ConflictError.new("Conflict: another commit since snapshot #{@base.snapshot_id} replaced a schema, table, view or macro that this transaction changes")
          end
          renumber(first)
          @seen = c.seen.dup
        end

        private def renumber(first : Int64) : Nil
          before, @first_id = @first_id, first
          return if before == first || before == Int64::MAX
          @editors.each_value(&.change.renumber(before, first - before))
          @editors = @editors.to_h { |id, editor| {id >= before ? id - before + first : id, editor} }
        end

        # Gives the changes of rows the new definitions of their tables.
        private def redefine(c : Commit) : Nil
          @editors.reject! do |id, editor|
            unless state = TableState.load(c.conn, @catalog.storage, c.current, id)
              editor.change.discard
              next true
            end
            editor.redefine(state.with_snapshot(@base), @catalog.settings(c.conn, state.info))
            false
          end
        end

        # :nodoc:
        def commit : ChangeResult
          changes = @editors.values.map(&.change)
          changes.each(&.finish)
          id = @base.snapshot_id
          unless @steps.empty? && changes.all?(&.empty?)
            id = @catalog.commit(@base, changes.map(&.claims)) do |commit|
              define(commit) unless @steps.empty?
              changes.each(&.apply(commit))
            end
          end
          release
          ChangeResult.new(id, changes.sum(&.inserted), changes.sum(&.updated), changes.sum(&.deleted))
        end

        private def define(c : Commit) : Nil
          run(c)
          claims = Claims.new
          c.altered_tables.each { |id| claims.alter(id) }
          claims.check(c.conn, @base, c.others)
          @editors.each do |id, editor|
            state = c.load(id).with_snapshot(@base)
            unless editor.change.fits?(state)
              raise ConflictError.new("Conflict: another commit since snapshot #{@base.snapshot_id} changed DuckLake table #{state.info.name}")
            end
            editor.change.state = state
          end
        end

        # :nodoc:
        def discard : Nil
          @editors.each_value(&.change.discard)
        end

        # :nodoc:
        def release : Nil
          @editors.each_value(&.change.release)
        end
      end

      class Catalog
        # Commits the changes that the block makes to one or more tables as one snapshot.
        #
        # The block runs again if another writer changed the same rows meanwhile, up to
        # `#max_retries` times. If it raises, nothing changes.
        #
        # ```
        # lake.transaction do |tx|
        #   tx.table("main", "orders").append([orders])
        #   tx.table("main", "stock").update({"reserved" => true}, where: Arrow::Predicate.eq("id", 5_i64))
        # end
        # ```
        #
        # Definitions can change in the same snapshot:
        #
        # ```
        # lake.transaction do |tx|
        #   tx.add_column("main", "orders", "currency", Arrow::DataType.utf8_view, default: "EUR")
        #   tx.create_table("main", "currencies", schema).append([currencies])
        # end
        # ```
        def transaction(pool : Arrow::MemoryPool = Arrow::MemoryPool.default, & : Transaction ->) : ChangeResult
          apply(pool) { |transaction| yield transaction }
        end

        # :nodoc:
        def apply(pool : Arrow::MemoryPool, & : Transaction ->) : ChangeResult
          retry_conflicts do
            transaction = Transaction.new(self, current_snapshot, pool)
            keep = false
            begin
              yield transaction
              result = transaction.commit
              keep = true
              result
            rescue ex : CommitUnknownError
              # The files can be part of the lake.
              keep = true
              transaction.release
              raise ex
            ensure
              transaction.discard unless keep
            end
          end
        end
      end

      # The clauses of a merge, tried in the order they are added.
      #
      # Conditions name the columns of the table directly, and those of the source with a prefix,
      # such as `source.amount`.
      class MergeClauses
        # When a clause applies.
        enum Kind
          Matched
          NotMatched
          NotMatchedBySource
        end

        # :nodoc:
        record Clause, kind : Kind, action : Symbol, condition : Arrow::Predicate?, columns : Array(String)?, set : Hash(String, Setting), block : Proc(Arrow::RecordBatch, Arrow::RecordBatch, Arrow::RecordBatch)?

        # :nodoc:
        #
        # Turns a constant into a value of the column that gets it.
        alias Setting = Proc(ColumnInfo, Scalar)

        # :nodoc:
        getter clauses = [] of Clause

        # Updates matched rows with the values of `columns` in the source, by default all that the
        # table also has except the keys, and with the constants in `set`.
        def when_matched_update(where : Arrow::Predicate? = nil, columns : Array(String)? = nil, set : Hash(String, _)? = nil) : self
          columns ||= [] of String if set
          add(Kind::Matched, :update, where, columns, set)
        end

        # Updates matched rows with a block. It gets a batch of rows of the table and a batch with
        # the source row of each, and returns a batch with the new values of some columns.
        def when_matched_update(where : Arrow::Predicate? = nil, &block : Arrow::RecordBatch, Arrow::RecordBatch -> Arrow::RecordBatch) : self
          @clauses << Clause.new(Kind::Matched, :update, where, nil, {} of String => Setting, block)
          self
        end

        # Deletes matched rows.
        def when_matched_delete(where : Arrow::Predicate? = nil) : self
          add(Kind::Matched, :delete, where)
        end

        # Leaves matched rows as they are, so that later clauses do not apply to them.
        def when_matched_ignore(where : Arrow::Predicate? = nil) : self
          add(Kind::Matched, :ignore, where)
        end

        # Inserts rows of the source without a match, with the values of `columns`, by default all
        # that the table also has, and the constants in `set`. Other columns get their default.
        def when_not_matched_insert(where : Arrow::Predicate? = nil, columns : Array(String)? = nil, set : Hash(String, _)? = nil) : self
          add(Kind::NotMatched, :insert, where, columns, set)
        end

        # Leaves out rows of the source without a match.
        def when_not_matched_ignore(where : Arrow::Predicate? = nil) : self
          add(Kind::NotMatched, :ignore, where)
        end

        # Sets columns to constants in rows of the table that no row of the source matches.
        def when_not_matched_by_source_update(set : Hash(String, _), where : Arrow::Predicate? = nil) : self
          add(Kind::NotMatchedBySource, :update, where, [] of String, set)
        end

        # Deletes rows of the table that no row of the source matches.
        def when_not_matched_by_source_delete(where : Arrow::Predicate? = nil) : self
          add(Kind::NotMatchedBySource, :delete, where)
        end

        # Leaves rows of the table that no row of the source matches as they are.
        def when_not_matched_by_source_ignore(where : Arrow::Predicate? = nil) : self
          add(Kind::NotMatchedBySource, :ignore, where)
        end

        private def add(kind : Kind, action : Symbol, where : Arrow::Predicate?, columns : Array(String)? = nil, set : Hash(String, _)? = nil) : self
          settings = {} of String => Setting
          set.try(&.each { |name, value| settings[name] = ->(column : ColumnInfo) { Defaults.value(value, column) } })
          @clauses << Clause.new(kind, action, where, columns, settings, nil)
          self
        end
      end

      # Prepares changes to the rows of one table in a `Transaction`.
      class TableEditor
        # Rows that are collected before they are written to a file.
        private MAX_PENDING = 256_i64 * 1024 * 1024

        # :nodoc:
        getter change : TableChange

        # :nodoc:
        def initialize(@catalog : Catalog, @state : TableState, settings : Settings, @pool : Arrow::MemoryPool, options : Arrow::Parquet::WriterOptions?)
          @options = options
          @writer = FileWriter.new(@catalog.storage, @state, settings, @pool, options)
          @change = TableChange.new(@catalog, @state, settings, @writer, @pool)
        end

        @options : Arrow::Parquet::WriterOptions?

        # :nodoc:
        #
        # Continues with another definition of the table.
        def redefine(state : TableState, settings : Settings) : Nil
          written = @writer.written
          @state = state
          @writer = FileWriter.new(@catalog.storage, state, settings, @pool, @options)
          @writer.written.concat(written)
          @change.redefine(state, settings, @writer)
        end

        # :nodoc:
        def check_no_nulls(name : String) : Nil
          column = @state.column(name)
          @change.claims.constrain(table_id)
          scan([column], [Arrow::Predicate.is_null(column.name)], false) do |batch, live|
            if live.any? { |row| batch[0].null?(row.to_i) }
              raise Arrow::SchemaError.new("Column #{column.name.inspect} of DuckLake table #{@state.info.name.inspect} has null values")
            end
            [] of UInt32
          end
        end

        # Schema of the table when the transaction began.
        def schema : Arrow::Schema
          @state.schema
        end

        # Appends rows, see `Table#append`.
        def append(batches : Array(Arrow::RecordBatch)) : Nil
          @change.claims.append(table_id)
          rows = RowSet.new(@writer.conform(batches))
          @change.inserted += rows.rows
          insert(rows)
        end

        # Replaces all rows, see `Table#overwrite`.
        def overwrite(batches : Array(Arrow::RecordBatch)) : Nil
          # Check the new rows first, since that needs no other data.
          rows = RowSet.new(@writer.conform(batches))
          begin
            delete
          rescue ex
            rows.release
            raise ex
          end
          @change.inserted += rows.rows
          insert(rows)
        end

        # Deletes rows, see `Table#delete`.
        def delete(where : Arrow::Predicate? = nil) : Nil
          change_rows
          if where
            filter = RowFilter.new(where, schema)
            names = filter.columns
            columns = @state.columns.select { |column| names.includes?(column.name) }
            scan(columns, [where], false) { |batch, live| live.select { |row| filter.matches?(batch, row.to_i) } }
          else
            clear
          end
        end

        private def clear : Nil
          files, kept, reader = load_files([] of Arrow::Predicate)
          kept.each do |file|
            next if @change.dropped?(file)
            @change.drop(file, files.counted?(file) ? files.row_count(file) : file.record_count - reader.deleted_positions(file, files, @pool).size)
          end
          files.inlined.each { |rows| @change.delete_inlined(rows.table, visible(rows).rows.map { |row| SQL.int(row[0]) }) }
          @change.files.dup.each { |file| @change.replace(file, [] of NewFile, file.record_count) }
          @change.inlined.dup.each { |rows| @change.replace(rows, nil, rows.rows) }
        end

        # Sets columns to constants, see `Table#update`.
        def update(set : Hash(String, _), where : Arrow::Predicate? = nil) : Nil
          raise ArgumentError.new("An update needs a column to set") if set.empty?
          values = set.map do |name, value|
            column = @state.column(name)
            {column.arrow_field, Defaults.value(value, column)}
          end
          target = Arrow::Schema.new(values.map(&.[0]))
          update(where) do |batch|
            Arrow::RecordBatch.new(target, constants(values, batch.physical_row_count), batch.physical_row_count)
          end
        end

        private def constants(values : Array({Arrow::Field, Scalar}), rows : Int32) : Array(Arrow::ColumnArray)
          columns = [] of Arrow::ColumnArray
          values.each { |field, value| columns << SQL.constant(value, field.data_type, rows, @pool) }
          columns
        rescue ex
          columns.try(&.each(&.release))
          raise ex
        end

        # Changes rows with a block, see `Table#update`.
        def update(where : Arrow::Predicate? = nil, &block : Arrow::RecordBatch -> Arrow::RecordBatch) : Nil
          change_rows
          filter = where.try { |predicate| RowFilter.new(predicate, schema) }
          pending = Pending.new
          begin
            scan(@state.columns, where ? [where] : [] of Arrow::Predicate, true) do |batch, live|
              matched = filter ? live.select { |row| filter.matches?(batch, row.to_i) } : live
              next matched if matched.empty?
              rows = take_table_columns(batch, matched)
              begin
                values = block.call(rows)
                begin
                  pending.add(replace(rows, values), row_ids(batch, matched))
                ensure
                  values.release unless values.same?(rows)
                end
              ensure
                rows.release
              end
              flush(pending) if pending.bytes > MAX_PENDING
              matched
            end
            flush(pending)
          ensure
            pending.release
          end
        end

        # Merges rows, see `Table#merge`.
        def merge(source : Array(Arrow::RecordBatch), on keys : Array(String), & : MergeClauses ->) : Nil
          clauses = MergeClauses.new
          yield clauses
          merge(source, keys, clauses)
        end

        # Updates and inserts rows, see `Table#upsert`.
        def upsert(source : Array(Arrow::RecordBatch), on keys : Array(String)) : Nil
          merge(source, keys, MergeClauses.new.when_matched_update.when_not_matched_insert)
        end

        # :nodoc:
        def merge(source : Array(Arrow::RecordBatch), keys : Array(String), clauses : MergeClauses) : Nil
          change_rows
          return if source.empty? && clauses.clauses.none?(&.kind.not_matched_by_source?)
          Merge.new(self, @state, @writer, @pool, source, keys, clauses.clauses).run
        end

        # :nodoc:
        def flush(pending : Pending, inserted : Bool = false) : Nil
          sets = pending.take
          until sets.empty?
            rows = sets.shift
            if inserted
              @change.inserted += rows.rows
            else
              @change.updated += rows.rows
              # a changed row counts as neither deleted nor inserted
              @change.deleted -= rows.rows
            end
            insert(rows)
          end
        ensure
          sets.try(&.each(&.release))
        end

        # :nodoc:
        def row_ids(batch : Arrow::RecordBatch, rows : Array(UInt32)) : Array(Int64)
          ids = batch[batch.columns.size - 1]
          rows.map { |row| Scalars.get(ids, row.to_i).as(Int64) }
        end

        # :nodoc:
        def take_table_columns(batch : Arrow::RecordBatch, rows : Array(UInt32)) : Arrow::RecordBatch
          whole = SQL.take(batch, rows, @pool)
          begin
            Arrow::RecordBatch.new(schema, whole.columns.first(@state.columns.size).map(&.retain.as(Arrow::ColumnArray)), rows.size)
          ensure
            whole.release
          end
        end

        # :nodoc:
        #
        # Returns `rows` with the columns that `values` has.
        def replace(rows : Arrow::RecordBatch, values : Arrow::RecordBatch) : Arrow::RecordBatch
          unless values.row_count == rows.physical_row_count
            raise ArgumentError.new("An update of #{rows.physical_row_count} rows returned #{values.row_count} rows")
          end
          dense = values.filtered? ? Arrow::Kernels.compact(values, @pool) : values.retain
          columns = [] of Arrow::ColumnArray
          begin
            known = dense.schema.fields.map { |field| @state.column(field.name).column_id }
            @state.columns.each_with_index do |column, i|
              index = known.index(column.column_id)
              columns << (index ? @writer.convert(dense[index], column) : rows[i].retain.as(Arrow::ColumnArray))
            end
            Arrow::RecordBatch.new(schema, columns, rows.physical_row_count)
          rescue ex
            columns.each(&.release)
            raise ex
          ensure
            dense.release
          end
        end

        # :nodoc:
        #
        # Reads the rows that can match `predicates`. The block gets a batch with `columns`, and with
        # the row id if `row_ids`, and the rows of it that are not deleted. It returns those to delete.
        # The row ids of rows that this transaction added are negative.
        def scan(columns : Array(ColumnInfo), predicates : Array(Arrow::Predicate), row_ids : Bool, & : Arrow::RecordBatch, Array(UInt32) -> Array(UInt32)) : Nil
          # The block can add rows, which it must not see again.
          added, added_inline = @change.files.dup, @change.inlined.dup
          files, kept, reader = load_files(predicates, columns)
          reader.prepare(kept)
          kept.each do |file|
            next if @change.dropped?(file)
            marks = @change.marks[file.data_file_id]? || TableChange::Marks.new(file, files.delete_files[file.data_file_id]?,
              files.delete_files[file.data_file_id]?.try { |entry| reader.read_deletes(entry, file.record_count, @pool).uniq!(&.[0]) } || [] of {Int64, Int64?},
              files.inlined_deletes[file.data_file_id]? || [] of Int64)
            dead = marks.dead
            next if dead.size == file.record_count
            deleted = scan_file(reader, file, columns, row_ids, dead) { |batch, live| yield batch, live }
            @change.delete(marks, deleted)
          end
          scan_inlined(files, columns, row_ids) { |batch, live| yield batch, live }
          added.each { |file| scan_added(file, columns, row_ids) { |batch, live| yield batch, live } }
          added_inline.each { |rows| scan_added(rows, columns, row_ids) { |batch, live| yield batch, live } }
        end

        # Reads one file without its rows at the positions `dead`, and returns the positions to delete.
        private def scan_file(reader : FileReader, file : DataFileInfo, columns : Array(ColumnInfo), row_ids : Bool, dead : Array(Int64), & : Arrow::RecordBatch, Array(UInt32) -> Array(UInt32)) : Array(Int64)
          deleted = [] of Int64
          position = 0_i64
          cursor = 0
          stream = reader.open(file, columns, @pool, row_ids: row_ids)
          begin
            while batch = stream.next_batch
              begin
                live = Array(UInt32).new(batch.physical_row_count)
                batch.physical_row_count.times do |row|
                  while cursor < dead.size && dead[cursor] < position + row
                    cursor += 1
                  end
                  live << row.to_u32 unless cursor < dead.size && dead[cursor] == position + row
                end
                (yield batch, live).each { |row| deleted << position + row } unless live.empty?
                position += batch.physical_row_count
              ensure
                batch.release
              end
            end
          ensure
            stream.close
          end
          raise DuckLakeError.new("DuckLake data file #{file.path.inspect} has #{position} rows instead of #{file.record_count}") unless position == file.record_count
          deleted
        end

        # Start of the row ids of new rows, which get their real ones when they are committed.
        private NEW_ROW_ID = Int64::MIN

        # Reads a file that this transaction wrote or added, and writes the rows that remain again.
        private def scan_added(file : NewFile, columns : Array(ColumnInfo), row_ids : Bool, & : Arrow::RecordBatch, Array(UInt32) -> Array(UInt32)) : Nil
          mapping = file.mapping
          info = DataFileInfo.new(-1_i64, @state.snapshot.snapshot_id, nil, file.path, file.record_count, file.size, file.footer_size,
            NEW_ROW_ID, file.partition.try(&.[0]), mapping ? -1_i64 : nil, nil, file.encryption_key)
          reader = FileReader.new(@catalog, @state, [info], mapping ? {-1_i64 => mapping} : {} of Int64 => Array(FileReader::MappedColumn))
          deleted = scan_file(reader, info, columns, row_ids, [] of Int64) { |batch, live| yield batch, live }
          return if deleted.empty?
          remaining = [] of NewFile
          if deleted.size < file.record_count
            rows = Pending.new
            begin
              scan_file(reader, info, @state.columns, true, deleted) do |batch, live|
                rows.add(take_table_columns(batch, live), row_ids(batch, live)) unless live.empty?
                [] of UInt32
              end
              rows.take.each do |set|
                begin
                  remaining.concat(@writer.write_group(set, file.partition, @writer.directory(file.path)))
                ensure
                  set.release
                end
              end
            ensure
              rows.release
            end
          end
          @change.replace(file, remaining, deleted.size.to_i64)
        end

        # Reads rows that this transaction added to the catalog database, and keeps those that remain.
        private def scan_added(rows : RowSet, columns : Array(ColumnInfo), row_ids : Bool, & : Arrow::RecordBatch, Array(UInt32) -> Array(UInt32)) : Nil
          indices = columns.map { |column| @state.columns.index! { |other| other.column_id == column.column_id } }
          fields = columns.map(&.arrow_field.with_nullable(true))
          fields << Arrow::Field.new(Footer::ROW_ID_NAME, Arrow::DataType.int64) if row_ids
          schema = Arrow::Schema.new(fields)
          deleted = rows.batches.map_with_index do |batch, b|
            count = batch.physical_row_count
            arrays = indices.map { |index| batch[index].retain.as(Arrow::ColumnArray) }
            arrays << Arrow::Int64Array.from_values(rows.row_ids.try(&.[b]) || Array.new(count) { |i| NEW_ROW_ID + i }, pool: @pool) if row_ids
            view = Arrow::RecordBatch.new(schema, arrays, count)
            begin
              (yield view, Array(UInt32).new(count, &.to_u32)).to_set
            ensure
              view.release
            end
          end
          total = deleted.sum(0_i64, &.size)
          return if total == 0
          ids = rows.row_ids
          kept_ids = ids ? [] of Array(Int64) : nil
          batches = [] of Arrow::RecordBatch
          rows.batches.each_with_index do |batch, b|
            live = Array(UInt32).new(batch.physical_row_count, &.to_u32).reject! { |row| deleted[b].includes?(row) }
            next if live.empty?
            batches << SQL.take(batch, live, @pool)
            kept_ids << live.map { |row| ids[b][row] } if ids && kept_ids
          end
          @change.replace(rows, batches.empty? ? nil : RowSet.new(batches, kept_ids), total)
        end

        # Rows of an inlined data table that this transaction did not delete.
        private def visible(rows : InlinedRows) : InlinedRows
          return rows unless ids = @change.inlined_row_deletes[rows.table.name]?.try(&.to_set)
          InlinedRows.new(rows.table, rows.columns, rows.rows.reject { |row| ids.includes?(SQL.int(row[0])) })
        end

        private def scan_inlined(files : FileSet, columns : Array(ColumnInfo), row_ids : Bool, & : Arrow::RecordBatch, Array(UInt32) -> Array(UInt32)) : Nil
          fields = columns.map(&.arrow_field.with_nullable(true))
          fields << Arrow::Field.new(Footer::ROW_ID_NAME, Arrow::DataType.int64) if row_ids
          schema = Arrow::Schema.new(fields)
          files.inlined.each do |all|
            rows = visible(all)
            stream = InlinedStream.new(rows, columns, schema, nil, @pool, row_ids ? 1 : 0)
            position = 0
            deleted = [] of Int64
            while batch = stream.next_batch
              begin
                live = Array(UInt32).new(batch.physical_row_count, &.to_u32)
                (yield batch, live).each { |row| deleted << SQL.int(rows.rows[position + row][0]) }
                position += batch.physical_row_count
              ensure
                batch.release
              end
            end
            @change.delete_inlined(rows.table, deleted)
          end
        end

        private def load_files(predicates : Array(Arrow::Predicate), columns : Array(ColumnInfo) = [] of ColumnInfo) : {FileSet, Array(DataFileInfo), FileReader}
          @catalog.backend.read do |conn|
            files = FileSet.load(conn, @catalog, @state, columns)
            kept = files.files
            unless predicates.empty?
              predicates = Path.normalize(predicates, schema)
              pruner = Pruner.new(conn, @state, predicates, files.index)
              kept = kept.reject { |file| pruner.prune?(file) }
            end
            {files, kept, FileReader.new(@catalog, @state, kept, FileReader.maps(conn, kept))}
          end
        end

        private def change_rows : Nil
          @change.claims.delete(table_id)
        end

        private def insert(rows : RowSet) : Nil
          @state.columns.each_with_index do |column, i|
            next if column.nullable? || rows.batches.none? { |batch| batch[i].null_count > 0 }
            rows.release
            raise Arrow::SchemaError.new("Null value in the required column #{column.name.inspect} of DuckLake table #{@state.info.name.inspect}")
          end
          @change.insert(rows)
        end

        private def table_id : Int64
          @state.info.table_id
        end
      end

      # :nodoc:
      #
      # New versions of rows that are not written yet.
      class Pending
        getter bytes = 0_i64
        # Rows that already have a row id.
        @known = [] of Arrow::RecordBatch
        @row_ids = [] of Array(Int64)
        # Rows that get one when they are committed.
        @new = [] of Arrow::RecordBatch

        # Takes over `batch`. Its `row_ids` are missing or negative if the rows are new.
        def add(batch : Arrow::RecordBatch, row_ids : Array(Int64)) : Nil
          if row_ids.empty? || row_ids[0] < 0
            @new << batch
          else
            @known << batch
            @row_ids << row_ids
          end
          @bytes += SQL.byte_size(batch)
        end

        # Returns the rows and forgets them.
        def take : Array(RowSet)
          sets = [] of RowSet
          sets << RowSet.new(@known, @row_ids) unless @known.empty?
          sets << RowSet.new(@new) unless @new.empty?
          @known = [] of Arrow::RecordBatch
          @new = [] of Arrow::RecordBatch
          @row_ids = [] of Array(Int64)
          @bytes = 0_i64
          sets
        end

        def release : Nil
          @known.each(&.release)
          @known.clear
          @new.each(&.release)
          @new.clear
        end
      end
    end
  end
end
