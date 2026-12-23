module Arrow
  module DuckLake
    alias FilePredicate = Arrow::Predicate

    # File-level min/max and null-count predicate pruner using `FileColumnStats`
    # and `Arrow::Predicate` trees, delegating bounds and null evaluation to
    # `Arrow::Stats::Pruner`.
    module FilePruner
      extend self

      def collect_predicate_columns(predicates : Enumerable(Arrow::Predicate)) : Set(String)
        cols = Set(String).new
        predicates.each(&.collect_columns(cols))
        cols
      end

      def can_prune?(
        file : DataFileRecord,
        columns_by_name : Hash(String, ColumnRecord),
        stats_by_col_id : Hash(Int64, FileColumnStats),
        predicates : Enumerable(Arrow::Predicate),
      ) : Bool
        preds = predicates.is_a?(Array(Arrow::Predicate)) ? predicates : predicates.to_a
        return false if preds.empty?

        referenced = collect_predicate_columns(preds)
        col_stats = Hash(String, Arrow::Stats::ColumnStats).new(initial_capacity: referenced.size)
        row_count = file.record_count
        effective_rows = row_count > 0_i64 ? row_count : 1_i64

        referenced.each do |col_name|
          col = columns_by_name[col_name]?
          next unless col

          if st = stats_by_col_id[col.column_id]?
            all_null = st.value_count > 0_i64 && st.null_count >= st.value_count
            if all_null
              col_stats[col_name] = Arrow::Stats::ColumnStats.new(
                null_count: Math.max(st.null_count, effective_rows),
              )
            else
              dt = Types.to_arrow_type(col.column_type)
              col_stats[col_name] = Arrow::Stats::ColumnStats.new(
                null_count: st.null_count,
                min: Arrow::Predicate.parse_partition_value(st.min_value, dt),
                max: Arrow::Predicate.parse_partition_value(st.max_value, dt),
              )
            end
          elsif col.begin_snapshot > file.begin_snapshot && col.initial_default.nil?
            # Column was added later via schema evolution with no initial default,
            # so all values in this older file are NULL.
            col_stats[col_name] = Arrow::Stats::ColumnStats.new(null_count: effective_rows)
          end
        end

        Arrow::Stats::Pruner.can_prune_all?(preds, effective_rows, col_stats)
      end

      # Rewrites predicates referencing current DuckLake column names to the historical
      # Parquet column names present in a specific data file (dropping sub-predicates
      # on columns absent from that file, while preserving logical soundness for AND/OR).
      def rewrite_for_file(
        predicates : Enumerable(Arrow::Predicate),
        name_map : Hash(String, String),
      ) : Array(Arrow::Predicate)
        out = [] of Arrow::Predicate
        predicates.each do |pred|
          if rewritten = rewrite_predicate(pred, name_map)
            out << rewritten
          end
        end
        out
      end

      private def rewrite_predicate(
        pred : Arrow::Predicate,
        name_map : Hash(String, String),
      ) : Arrow::Predicate?
        case pred.kind
        when .always_false?
          pred
        when .and?
          l = pred.left.try { |p| rewrite_predicate(p, name_map) }
          r = pred.right.try { |p| rewrite_predicate(p, name_map) }
          if l && r
            Arrow::Predicate.and(l, r)
          else
            l || r
          end
        when .or?
          l = pred.left.try { |p| rewrite_predicate(p, name_map) }
          r = pred.right.try { |p| rewrite_predicate(p, name_map) }
          (l && r) ? Arrow::Predicate.or(l, r) : nil
        when .not?
          inner = pred.left.try { |p| rewrite_predicate(p, name_map) }
          inner ? Arrow::Predicate.not(inner) : nil
        when .is_null?
          mapped = name_map[pred.column]?
          mapped ? Arrow::Predicate.is_null(mapped) : nil
        when .is_not_null?
          mapped = name_map[pred.column]?
          mapped ? Arrow::Predicate.is_not_null(mapped) : nil
        when .compare?
          mapped = name_map[pred.column]?
          return nil unless mapped
          val = pred.value
          return nil if val.nil?
          Arrow::Predicate.new(
            Arrow::Predicate::Kind::Compare,
            column: mapped,
            op: pred.op,
            value: val,
          )
        when .in_list?
          mapped = name_map[pred.column]?
          return nil unless mapped
          vals = pred.values
          return nil if vals.nil?
          Arrow::Predicate.in_list(mapped, vals, negated: pred.negated?)
        else
          nil
        end
      end
    end
  end
end
