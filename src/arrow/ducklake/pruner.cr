module Arrow
  module DuckLake
    alias FilePredicate = Arrow::Parquet::RowGroupPredicate

    # File-level min/max and null-count predicate pruner using `FileColumnStats`
    # and pure `Arrow::Parquet::RowGroupPredicate` trees.
    module FilePruner
      extend self

      def collect_predicate_columns(predicates : Enumerable(Arrow::Parquet::RowGroupPredicate)) : Set(String)
        cols = Set(String).new
        predicates.each { |p| collect_cols_rec(p, cols) }
        cols
      end

      private def collect_cols_rec(pred : Arrow::Parquet::RowGroupPredicate, cols : Set(String)) : Nil
        case pred.kind
        when .and?, .or?
          pred.left.try { |l| collect_cols_rec(l, cols) }
          pred.right.try { |r| collect_cols_rec(r, cols) }
        when .compare?, .in_list?
          cols << pred.column unless pred.column.empty?
        end
      end

      def can_prune?(
        file : DataFileRecord,
        columns_by_name : Hash(String, ColumnRecord),
        stats_by_col_id : Hash(Int64, FileColumnStats),
        predicates : Enumerable(Arrow::Parquet::RowGroupPredicate),
      ) : Bool
        predicates.any? do |pred|
          predicate_prunes?(file, columns_by_name, stats_by_col_id, pred)
        end
      end

      # Rewrites predicates referencing current DuckLake column names to the historical
      # Parquet column names present in a specific data file (dropping sub-predicates
      # on columns absent from that file, while preserving logical soundness for AND/OR).
      def rewrite_for_file(
        predicates : Enumerable(Arrow::Parquet::RowGroupPredicate),
        name_map : Hash(String, String),
      ) : Array(Arrow::Parquet::RowGroupPredicate)
        out = [] of Arrow::Parquet::RowGroupPredicate
        predicates.each do |pred|
          if rewritten = rewrite_predicate(pred, name_map)
            out << rewritten
          end
        end
        out
      end

      private def rewrite_predicate(
        pred : Arrow::Parquet::RowGroupPredicate,
        name_map : Hash(String, String),
      ) : Arrow::Parquet::RowGroupPredicate?
        case pred.kind
        when .and?
          l = pred.left.try { |p| rewrite_predicate(p, name_map) }
          r = pred.right.try { |p| rewrite_predicate(p, name_map) }
          if l && r
            Arrow::Parquet::RowGroupPredicate.and(l, r)
          else
            l || r
          end
        when .or?
          l = pred.left.try { |p| rewrite_predicate(p, name_map) }
          r = pred.right.try { |p| rewrite_predicate(p, name_map) }
          (l && r) ? Arrow::Parquet::RowGroupPredicate.or(l, r) : nil
        when .compare?
          mapped = name_map[pred.column]?
          return nil unless mapped
          val = pred.value
          return nil if val.nil?
          Arrow::Parquet::RowGroupPredicate.new(
            Arrow::Parquet::RowGroupPredicate::Kind::Compare,
            column: mapped,
            op: pred.op,
            value: val,
          )
        when .in_list?
          mapped = name_map[pred.column]?
          return nil unless mapped
          vals = pred.values
          return nil if vals.nil?
          Arrow::Parquet::RowGroupPredicate.in_list(mapped, vals)
        else
          nil
        end
      end

      private def predicate_prunes?(
        file : DataFileRecord,
        columns_by_name : Hash(String, ColumnRecord),
        stats_by_col_id : Hash(Int64, FileColumnStats),
        pred : Arrow::Parquet::RowGroupPredicate,
      ) : Bool
        case pred.kind
        when .and?
          l = pred.left
          r = pred.right
          return false unless l && r
          predicate_prunes?(file, columns_by_name, stats_by_col_id, l) ||
            predicate_prunes?(file, columns_by_name, stats_by_col_id, r)
        when .or?
          l = pred.left
          r = pred.right
          return false unless l && r
          predicate_prunes?(file, columns_by_name, stats_by_col_id, l) &&
            predicate_prunes?(file, columns_by_name, stats_by_col_id, r)
        when .compare?
          val = pred.value
          return false if val.nil?
          compare_prunes?(file, columns_by_name, stats_by_col_id, pred.column, pred.op, val)
        when .in_list?
          vals = pred.values
          return false if vals.nil? || vals.empty?
          vals.all? do |v|
            compare_prunes?(file, columns_by_name, stats_by_col_id, pred.column, Arrow::Parquet::PredicateOp::Eq, v)
          end
        else
          false
        end
      end

      private def compare_prunes?(
        file : DataFileRecord,
        columns_by_name : Hash(String, ColumnRecord),
        stats_by_col_id : Hash(Int64, FileColumnStats),
        col_name : String,
        op : Arrow::Parquet::PredicateOp,
        val : Arrow::Parquet::PredicateValue,
      ) : Bool
        col = columns_by_name[col_name]?
        return false unless col

        st = stats_by_col_id[col.column_id]?
        # If column did not exist in this older file (added later via schema evolution),
        # all values for this column in this file are NULL -> any non-null comparison prunes it.
        if st.nil?
          return true if col.begin_snapshot > file.begin_snapshot && col.initial_default.nil?
          return false
        end

        return true if st.value_count > 0 && st.null_count == st.value_count

        min_s = st.min_value
        max_s = st.max_value
        return false unless min_s && max_s

        dt = Types.to_arrow_type(col.column_type)
        case dt.kind
        when .int8?, .int16?, .int32?, .int64?, .date32?, .timestamp?, .duration?
          lo = min_s.to_i64? || return false
          hi = max_s.to_i64? || return false
          iv = to_i64?(val) || return false
          prune_range?(lo, hi, iv, op)
        when .uint8?, .uint16?, .uint32?, .uint64?
          lo = min_s.to_u64? || return false
          hi = max_s.to_u64? || return false
          if neg_signed?(val)
            return op.eq? || op.lt? || op.lte?
          end
          uv = to_u64?(val) || return false
          prune_range?(lo, hi, uv, op)
        when .float32?, .float64?
          lo = min_s.to_f64? || return false
          hi = max_s.to_f64? || return false
          return false if lo.nan? || hi.nan?
          fv = to_f64?(val) || return false
          return false if fv.nan?
          prune_range?(lo, hi, fv, op)
        when .boolean?
          lo = min_s.downcase == "true" ? 1 : 0
          hi = max_s.downcase == "true" ? 1 : 0
          vb = val.as?(Bool)
          return false if vb.nil?
          prune_range?(lo, hi, vb ? 1 : 0, op)
        when .utf8_view?
          sv = val.as?(String)
          return false unless sv
          prune_range?(min_s, max_s, sv, op)
        else
          false
        end
      end

      private def neg_signed?(val : Arrow::Parquet::PredicateValue) : Bool
        case val
        when Int8, Int16, Int32, Int64
          val < 0
        else
          false
        end
      end

      private def to_i64?(val : Arrow::Parquet::PredicateValue) : Int64?
        case val
        when Int8, Int16, Int32, Int64
          val.to_i64
        when UInt8, UInt16, UInt32
          val.to_i64
        when UInt64
          val <= Int64::MAX.to_u64 ? val.to_i64 : nil
        else
          nil
        end
      end

      private def to_u64?(val : Arrow::Parquet::PredicateValue) : UInt64?
        case val
        when UInt8, UInt16, UInt32, UInt64
          val.to_u64
        when Int8, Int16, Int32, Int64
          val >= 0 ? val.to_u64 : nil
        else
          nil
        end
      end

      private def to_f64?(val : Arrow::Parquet::PredicateValue) : Float64?
        case val
        when Float32, Float64
          val.to_f64
        when Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64
          val.to_f64
        else
          nil
        end
      end

      private def prune_range?(lo, hi, val, op : Arrow::Parquet::PredicateOp) : Bool
        case op
        when .eq?  then val < lo || val > hi
        when .lt?  then lo >= val
        when .lte? then lo > val
        when .gt?  then hi <= val
        when .gte? then hi < val
        else            false
        end
      end
    end
  end
end
