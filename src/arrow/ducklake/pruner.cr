module Arrow
  module DuckLake
    # Canonical file-pruning predicate alias (`Arrow::Predicate`).
    alias FilePredicate = Arrow::Predicate

    # File-level min/max and null-count predicate pruner using `FileColumnStats`
    # and `Arrow::Predicate` trees, delegating bounds and null evaluation to
    # `Arrow::Stats::Pruner`.
    #
    # ```
    # preds = [Arrow::Predicate.gt("revenue", 100.0)]
    # skipped = Arrow::DuckLake::FilePruner.can_prune?(data_file, cols_by_name, stats_by_col_id, preds)
    # ```
    module FilePruner
      extend self

      # Returns the set of column names referenced across all `predicates`.
      #
      # ```
      # cols = Arrow::DuckLake::FilePruner.collect_predicate_columns([Arrow::Predicate.gt("amount", 10.0)])
      # cols.includes?("amount") # => true
      # ```
      def collect_predicate_columns(predicates : Enumerable(Arrow::Predicate)) : Set(String)
        Arrow::Predicate.collect_columns(predicates)
      end

      # Returns `true` if `file` can be provably skipped for all `predicates` using
      # per-file min/max and null-count bounds in `stats_by_col_id`.
      #
      # Columns added in snapshots newer than `file.begin_snapshot` without an
      # `initial_default` are treated as all-NULL within `file`.
      #
      # ```
      # preds = [Arrow::Predicate.gt("revenue", 1000.0)]
      # if Arrow::DuckLake::FilePruner.can_prune?(data_file, cols_by_name, stats_by_col_id, preds)
      #   puts "Skipping #{data_file.path}"
      # end
      # ```
      def can_prune?(
        file : DataFileRecord,
        columns_by_name : Hash(String, ColumnRecord),
        stats_by_col_id : Hash(Int64, FileColumnStats),
        predicates : Enumerable(Arrow::Predicate),
      ) : Bool
        preds = predicates.is_a?(Array(Arrow::Predicate)) ? predicates : predicates.to_a
        return false if preds.empty?

        referenced = Arrow::Predicate.collect_columns(preds)
        col_stats = Hash(String, Arrow::Stats::ColumnStats).new(initial_capacity: referenced.size)
        temporal_fields : Array(Arrow::Field)? = nil
        row_count = file.record_count
        effective_rows = row_count > 0_i64 ? row_count : 1_i64

        referenced.each do |col_name|
          col = columns_by_name[col_name]?
          next unless col

          dt = Types.to_arrow_type(col.column_type)
          if dt.kind.date32? || dt.kind.timestamp?
            (temporal_fields ||= [] of Arrow::Field) << Arrow::Field.new(col.column_name, dt, nullable: col.nullable?)
          end

          if st = stats_by_col_id[col.column_id]?
            all_null = st.value_count > 0_i64 && st.null_count >= st.value_count
            if all_null
              col_stats[col_name] = Arrow::Stats::ColumnStats.new(
                null_count: Math.max(st.null_count, effective_rows),
              )
            else
              col_stats[col_name] = Arrow::Stats::ColumnStats.new(
                null_count: st.null_count,
                min: Arrow::Predicate.parse_partition_value(st.min_value, dt),
                max: upper_bound(Arrow::Predicate.parse_partition_value(st.max_value, dt), st),
              )
            end
          elsif col.begin_snapshot > file.begin_snapshot && col.initial_default.nil?
            # Column was added later via schema evolution with no initial default,
            # so all values in this older file are NULL.
            col_stats[col_name] = Arrow::Stats::ColumnStats.new(null_count: effective_rows)
          end
        end

        if tfields = temporal_fields
          preds = Arrow::Predicate.normalize_for_schema(preds, Arrow::Schema.new(tfields))
        end

        Arrow::Stats::Pruner.can_prune_all?(preds, effective_rows, col_stats)
      end

      # NaN is not part of the statistics, so a file with a single float value may
      # hold other values too and must survive an inequality filter.
      private def upper_bound(value : Arrow::PredicateValue, stats : FileColumnStats) : Arrow::PredicateValue
        return value unless value.is_a?(Float32 | Float64) && stats.min_value == stats.max_value
        value.next_float
      end
    end
  end
end
