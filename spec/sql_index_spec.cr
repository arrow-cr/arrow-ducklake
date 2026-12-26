require "./sql_helper"

private def plan(table, *predicates) : Array(Int64)
  table.plan_scan(predicates: predicates.to_a).files.map(&.data_file_id)
end

module Arrow::DuckLake
  describe SQL::FileCache do
    it "follows what other writers do" do
      with_lake(inline: 3) do |lake, pool, dir|
        open = -> { Arrow::DuckLake.open_sqlite("#{dir}/lake.sqlite", data_inlining_row_limit: 3) }
        # `reader` keeps what it has read, `lake` changes the table, and `fresh` knows nothing
        reader = open.call
        table = lake.create_table("main", "t", schema(i: DT.int32, k: DT.int32), partition_by: ["k"])
        other = lake.create_table("main", "u", schema(i: DT.int32))
        cached = reader.table("main", "t")
        steps = {
          "append"       => -> { 4.times { |k| append(table, pool, (0...6).map { |i| k * 10 + i }, [k] * 6) } },
          "other table"  => -> { append(other, pool, (0...9).to_a); lake.merge_adjacent_files(pool: pool) },
          "inline"       => -> { append(table, pool, [100], [1]) },
          "delete some"  => -> { table.delete(Pred.eq("i", 12), pool: pool) },
          "delete file"  => -> { table.delete(Pred.eq("k", 2), pool: pool) },
          "add"          => -> { append(table, pool, (200...206).to_a, [0] * 6) },
          "many"         => -> { 3.times { |i| append(table, pool, (300 + i...306 + i).to_a, [1] * 6) } },
          "retype"       => -> { lake.change_column_type("main", "t", "i", DT.int64) },
          "large"        => -> { append(table, pool, (0_i64...5_i64).map(&.+(1_i64 << 40)).to_a, [1] * 5) },
          "flush"        => -> { lake.flush_inlined_data(pool: pool) },
          "merge"        => -> { lake.merge_adjacent_files(pool: pool) },
          "rewrite"      => -> { lake.rewrite_data_files(delete_threshold: 0.0, pool: pool) },
          "partition"    => -> { lake.set_partitioning("main", "t", ["bucket(3, i)"]) },
          "append again" => -> { append(table, pool, (400_i64...420_i64).to_a, [7] * 20) },
          "expire"       => -> { table.delete(Pred.eq("i", 400_i64), pool: pool); lake.expire_snapshots(older_than_snapshot_id: lake.current_snapshot_id); append(table, pool, (500_i64...505_i64).to_a, [7] * 5) },
          "rename"       => -> { lake.rename_column("main", "t", "k", "z"); lake.add_column("main", "t", "k", DT.int32) },
        }
        begin
          steps.each do |name, step|
            before = cached.current_snapshot_id
            2.times do |round|
              step.call if round == 0
              fresh = open.call
              begin
                expected = fresh.table("main", "t")
                [Pred.eq("i", 12), Pred.gt("i", 300), Pred.eq("k", 1), Pred.is_null("k"), Pred.lt("i", 3).and(Pred.eq("k", 0))].each do |predicate|
                  {name, plan(cached, predicate)}.should eq({name, plan(expected, predicate)})
                end
                {name, rows(cached, pool)}.should eq({name, rows(expected, pool)})
                {name, cached.row_count}.should eq({name, expected.row_count})
                if name != "expire"
                  old = fresh.table("main", "t").at_snapshot(before.not_nil!)
                  {name, plan(cached.at_snapshot(before.not_nil!), Pred.gt("i", 300))}.should eq({name, plan(old, Pred.gt("i", 300))})
                end
              ensure
                fresh.close
              end
            end
          end
        ensure
          reader.close
        end
      end
    end

    it "reads only what is new, unless files were replaced or the lake is another one" do
      with_lake do |lake, pool, _|
        table = lake.create_table("main", "t", schema(i: DT.int32))
        3.times { |i| append(table, pool, [i]) }
        load = -> { lake.backend.read { |conn| SQL::FileSet.load(conn, lake, table.state) }.index }
        first = load.call
        load.call.should be(first)
        append(table, pool, [3])
        second = load.call
        second.should_not be(first)
        first.files.size.should eq(3)
        # the paths were not read again
        second.files.zip?(first.files) { |a, b| a.path.should be(b.path) if b }
        second.files.size.should eq(4)
        lake.merge_adjacent_files(pool: pool)
        load.call.files.size.should eq(1)
        cache = SQL::FileCache.new(limit: 0)
        lake.backend.read { |conn| cache.fetch(conn, lake.storage, table.state, true).should_not be(cache.fetch(conn, lake.storage, table.state, true)) }
        last = load.call
        lake.backend.write { |conn| conn.exec("UPDATE ducklake_snapshot SET snapshot_time = '2020-01-01 00:00:00+00' WHERE snapshot_id = ?", [lake.current_snapshot_id] of SQL::Value) }
        load.call.should_not be(last)
      end
    end
  end
end
