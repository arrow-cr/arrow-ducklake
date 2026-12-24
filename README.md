# arrow-ducklake

Pure-Crystal Arrow-native [DuckLake](https://ducklake.select) lakehouse table format and catalog engine (`Arrow::DuckLake`) built over `ObjectStore`, `Arrow::Parquet`, and `Arrow::Dataset`.

## Features

- **Uniform `Arrow::Dataset` Interfaces:**
  - `Arrow::DuckLake::Catalog` implements `Arrow::Dataset::Catalog` (`list_namespaces`, `list_tables(namespace : Array(String))`, `table_exists?`, `open_table`, `drop_table`), alongside schema/table CRUD (`create_schema`, `drop_schema`, `create_table`, `table`, `table_at_snapshot`, `table_as_of`).
  - `Arrow::DuckLake::Table` implements `Arrow::Dataset::WritableTable` (`append`, `append_stream`, `overwrite`) and `Arrow::Dataset::VersionedTable` (`plan_scan`, `scan`, `read_batches`, `at_snapshot`, `as_of`, `snapshot_history`, `refresh`, `current_snapshot_id`, `pinned_snapshot_id`, `pinned?`).
- **7 Normalized Metadata Tables:** `Snapshot`, `SchemaRecord`, `TableRecord`, `ColumnRecord`, `DataFileRecord`, `DeleteFileRecord`, and `FileColumnStats`, plus pure Arrow `RecordBatch` readers (`MetadataTables` / `Catalog#read_metadata_table`) for inspecting catalog state.
- **Pluggable Transactional Metadata Stores:** Pure-Crystal `MetadataStore` interface with thread-safe `MemoryMetadataStore` and JSON-checkpointed `ObjectStoreMetadataStore` (`Sync::RWLock` with atomic rollback on exception — no external SQL database required).
- **Schema Evolution by Permanent `column_id`:** Full `add_column`, `rename_column`, and `drop_column` support with historical column-ID alignment and typed null-fill when reading older Parquet data files.
- **Snapshot Time-Travel & Maintenance:** Multi-snapshot isolation (`Table#at_snapshot`, `Table#as_of`, `Table#snapshot_history`, `Catalog#table_at_snapshot`), `append`/`append_batches`, `overwrite`/`overwrite_batches`, `delete_files`, positional delete files (`write_delete_file`, `add_delete_file`), and `expire_snapshots` with optional orphan file cleanup.
- **Canonical `Arrow::Predicate` Pruning & Statistics Collection:** `StatsCollector` computes per-column min/max/null/value counts; `FilePruner` evaluates `Arrow::Predicate` trees before opening Parquet files and forwards rewritten predicates into Parquet row-group and Split-Block Bloom Filter pruning.
- **Shared Error Markers:** `NotFoundError` (`Arrow::Dataset::NotFoundError`), `ConflictError` (`Arrow::Dataset::ConflictError`), and `AlreadyExistsError` (`Arrow::Dataset::AlreadyExistsError`).
- **Streaming Arrow Scans:** `Table#plan_scan` (`#scan_plan`), `Table#scan` (`#open_stream`), and `Table#read_batches` (`Arrow::BatchStream`) with positional (`projection:`) or named (`columns:`) projection, predicate pruning, row limits, optional parallel multi-file decoding (`-Dexecution_context`), and off-GC `Arrow::MemoryPool` management.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  arrow-ducklake:
    github: arrow-cr/arrow-ducklake
    version: ~> 1.0.0
```

**Native prerequisites:** `libzstd-dev` and `pkg-config` (via `arrow-parquet`).

## Quick Example

```crystal
require "arrow-ducklake"

pool = Arrow::MemoryPool.new
store = ObjectStore::MemoryObjectStore.new
catalog = Arrow::DuckLake::Catalog.open(store, "warehouse")

catalog.create_schema("analytics")
schema = Arrow::Schema.new([
  Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
  Arrow::Field.new("amount", Arrow::DataType.float64, nullable: false),
])
catalog.create_table("analytics", "sales", schema)

tbl = catalog.open_table(["analytics"], "sales")

batch = Arrow::RecordBatch.new(schema, [
  Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
  Arrow::Float64Array.from_values([10.0, 250.0], pool: pool),
] of Arrow::ColumnArray)

snap1 = begin
  tbl.append([batch], pool: pool)
ensure
  batch.release
end

# Schema evolution by permanent column_id
tbl.rename_column("amount", "revenue")
tbl.add_column("tier", Arrow::DataType.utf8_view, nullable: true)

# Canonical Arrow::Predicate pruning + named column projection
pred = Arrow::Predicate.gt("revenue", 100.0)
plan = tbl.plan_scan(columns: ["id", "revenue", "tier"], predicates: [pred])
results = plan.read_batches(pool: pool)
results.each(&.release)

# VersionedTable time-travel & history
history = tbl.snapshot_history
historical = tbl.at_snapshot(snap1)
as_of_view = tbl.as_of(Time.utc.to_unix_ms)
```

## Testing

```bash
crystal tool format --check src spec
crystal spec
crystal spec -Dexecution_context
```

## License

MIT
