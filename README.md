# arrow-ducklake

Pure-Crystal Arrow-native [DuckLake](https://ducklake.select) lakehouse table format and catalog engine (`Arrow::DuckLake`):

- **7 Normalized Metadata Tables:** `Snapshot`, `SchemaRecord`, `TableRecord`, `ColumnRecord`, `DataFileRecord`, `DeleteFileRecord`, and `FileColumnStats`, plus pure Arrow `RecordBatch` readers (`MetadataTables`) for inspecting catalog state.
- **Pluggable Transactional Metadata Stores:** `MetadataStore` interface with thread-safe `MemoryMetadataStore` and JSON-checkpointed `ObjectStoreMetadataStore` (`Sync::RWLock` with atomic rollback on exception).
- **Schema Evolution by Permanent `column_id`:** Full `add_column`, `rename_column`, and `drop_column` support with historical column-ID alignment and typed null-fill when reading older Parquet data files.
- **Snapshot Time-Travel & Maintenance:** Multi-snapshot isolation (`table_at_snapshot`), `append_batches`, `overwrite_batches`, `delete_files`, positional delete files (`write_delete_file` / `add_delete_file`), and `expire_snapshots` with optional orphan file cleanup.
- **Statistics Collection & Predicate Pruning:** `StatsCollector` computes per-column min/max/null/value counts; `FilePruner` evaluates `Arrow::Parquet::RowGroupPredicate` trees before opening Parquet files and forwards rewritten predicates into `Arrow::Parquet::Reader` row-group and Bloom-filter pruning.
- **Streaming Arrow Scans:** `Table#scan_plan`, `Table#read_batches`, and `Table#open_stream` (`Arrow::BatchStream`) with column projection, predicate pruning, row limits, and off-GC `Arrow::MemoryPool` management.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  arrow-ducklake:
    github: arrow-cr/arrow-ducklake
    branch: main
```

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

batch = Arrow::RecordBatch.new(schema, [
  Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
  Arrow::Float64Array.from_values([10.0, 250.0], pool: pool),
] of Arrow::ColumnArray)

snap = catalog.append_batches("analytics", "sales", [batch], pool)
batch.release

catalog.rename_column("analytics", "sales", "amount", "revenue")
catalog.add_column("analytics", "sales", "tier", Arrow::DataType.utf8_view, nullable: true)

tbl = catalog.table("analytics", "sales")
pred = Arrow::Parquet::RowGroupPredicate.gt("revenue", 100.0)
results = tbl.read_batches(predicates: [pred], pool: pool)
results.each(&.release)
```

## Testing

```bash
crystal tool format --check src spec
crystal spec
crystal spec -Dexecution_context
```
