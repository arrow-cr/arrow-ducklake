# arrow-ducklake

[DuckLake](https://ducklake.select) lakehouse tables for Crystal (`Arrow::DuckLake`), built over `ObjectStore`, `Arrow::Parquet` and `Arrow::Dataset`. Lakes with an SQLite or PostgreSQL catalog follow the published DuckLake 1.1 specification: DuckDB's `ducklake` extension and this shard can read and change the same lake at the same time.

## Choosing a catalog

| Catalog | Require | Open with | Shared with DuckDB |
| --- | --- | --- | --- |
| SQLite file | `arrow-ducklake/sqlite` | `DuckLake.open_sqlite` | yes |
| PostgreSQL | `arrow-ducklake/postgres` | `DuckLake.open_postgres` | yes |
| JSON files in an object store | `arrow-ducklake` | `DuckLake::Catalog.open` | no |

**Use SQLite for new lakes** when all writers run on one machine, and PostgreSQL otherwise. The cost of a commit does not depend on the size of the lake, and every DuckLake client can open it. The JSON catalog needs neither a database nor a native library, so it stays the choice for writers that share nothing but an object store.

Catalogs in a DuckDB database file cannot be opened, because only DuckDB can read that format. Copy such a lake to a new catalog with `COPY FROM DATABASE` in DuckDB. MySQL catalogs are not supported.

## Installation

Add this to your application's `shard.yml`, with the driver of the catalog database that you use:

```yaml
dependencies:
  arrow-ducklake:
    github: arrow-cr/arrow-ducklake
    version: ~> 1.0.0
  sqlite3: # for arrow-ducklake/sqlite
    github: crystal-lang/crystal-sqlite3
    version: ~> 0.24.0
  pg: # for arrow-ducklake/postgres
    github: will/crystal-pg
    version: ~> 0.32.0
```

**Native prerequisites:** `libzstd-dev` and `pkg-config` (via `arrow-parquet`), `libssl-dev` (via `object-store`, and for encrypted lakes), and `libsqlite3-dev` for SQLite catalogs.

## Quick Example

```crystal
require "arrow-ducklake/sqlite"

pool = Arrow::MemoryPool.new
lake = Arrow::DuckLake.open_sqlite("metadata.sqlite", data_path: "lake/")

schema = Arrow::Schema.new([
  Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
  Arrow::Field.new("amount", Arrow::DataType.float64),
])
sales = lake.create_table("main", "sales", schema)

batch = Arrow::RecordBatch.new(schema, [
  Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
  Arrow::Float64Array.from_values([10.0, 250.0], pool: pool),
] of Arrow::ColumnArray)
begin
  snapshot = sales.append([batch], pool: pool)
  sales.upsert([batch], on: ["id"], pool: pool)
ensure
  batch.release
end

sales.update({"amount" => 0.0}, where: Arrow::Predicate.gt("amount", 100.0), pool: pool)
sales.delete(Arrow::Predicate.eq("id", 1_i64), pool: pool)

# Files are skipped by their statistics, but the batches can hold rows that do not match.
sales.read_batches(pool: pool, predicates: [Arrow::Predicate.lt("amount", 5.0)]).each(&.release)
sales.at_snapshot(snapshot).read_batches(pool: pool).each(&.release)
lake.close
```

DuckDB opens the same lake:

```sql
ATTACH 'ducklake:sqlite:metadata.sqlite' AS lake;
SELECT * FROM lake.sales;
```

## SQL catalogs

`DuckLake.open` takes the locations that DuckDB attaches, such as `ducklake:sqlite:metadata.sqlite` or `ducklake:postgres:host=localhost dbname=lake`. `store:` puts the data files in any `ObjectStore`; with `data_path: "s3://bucket/lake/"` the paths stay readable for DuckDB. An existing lake knows its data path; open one whose files were moved with `override_data_path: true`.

Tables implement `Arrow::Dataset::WritableTable` and `Arrow::Dataset::VersionedTable`, and catalogs `Arrow::Dataset::Catalog`.

### Changing rows

- `append`, `append_stream`, `overwrite`, `delete`, `update` (with constants or a block) and `upsert`.
- `merge` has every clause of `MERGE INTO`:

  ```crystal
  sales.merge([changes], on: ["id"], pool: pool) do |merge|
    merge.when_matched_delete(where: Arrow::Predicate.eq("source.closed", true))
    merge.when_matched_update
    merge.when_not_matched_insert
  end
  ```
- `transaction` commits changes to any number of tables, of their rows and of their definitions, as one snapshot. Later changes in it see the earlier ones:

  ```crystal
  lake.transaction(pool: pool) do |tx|
    tx.table("main", "sales").append([batch])
    tx.table("main", "sales").delete(Arrow::Predicate.eq("amount", 0.0))
    tx.add_column("main", "stock", "reserved", Arrow::DataType.boolean, default: false)
    tx.table("main", "stock").update({"reserved" => true}, where: Arrow::Predicate.eq("id", 5_i64))
    tx.create_table("main", "archive", schema)
  end
  ```
- `add_files` adds existing Parquet files without copying them.
- `insertions`, `deletions`, `changes` and `change_stream` give the rows that a range of snapshots changed.

Small changes go into the catalog database itself, by default up to 10 rows, as DuckDB does. Set the option `data_inlining_row_limit` to change that.

A change that loses a race against another writer is redone up to `max_retries` times and then raises `ConflictError`. Appends never conflict with each other. A commit also waits for clients that have written to the catalog in a transaction that is still open, for 30 seconds or, with PostgreSQL, the `lock_timeout` of the server if it has one. `busy_timeout:` sets another limit; after it comes a `ConflictError`. `CommitUnknownError` means that the connection broke during the commit, which may or may not have happened. `StorageError` means that files could not be read or written, for instance because the disk is full, and has the error of the store as its cause. A commit did not happen then, but upkeep can have deleted some files already. All errors that come from the lake, its files or its database are `Arrow::Error`s.

### Definitions

- Schemas, also nested ones, tables, views, macros, and tags or comments on all of them.
- Columns can be added with a default, renamed, dropped, made nullable or not, and promoted to a wider type. Files keep their contents; columns are matched by permanent identifiers. Fields of structs can change in the same ways, by paths such as `customer.address`; `add_field` adds one.
- `partition_by: ["region", "month(at)", "bucket(16, id)"]` and `sort_by: ["at"]`, or `SortKey`s for another direction, when a table is created, or `set_partitioning` and `set_sort_keys` later.
- Defaults can be expressions such as `now()`, `uuid()` or `upper('a') || 1`. `SQL::Expression` lists what is evaluated here. Rows without a value for a column with any other expression are refused, and only DuckDB can write them.
- Views and macros hold SQL, which this shard stores for other clients but does not run: `list_views` gives the text, and opening a view as a table raises an error.
- `set_option` sets the options of DuckLake for a lake, a schema or a table, and all of them are followed here except `per_thread_output`, which is about how DuckDB divides its work. `parquet_row_group_size_bytes` counts bytes of the Arrow data.

### Column types

Every type of the DuckLake specification can be read, written, kept in the catalog database as DuckDB keeps it, and skipped by statistics, also inside structs, lists and maps.

| DuckLake | Arrow |
| --- | --- |
| `boolean`, `int8` to `int64`, `uint8` to `uint64`, `float32`, `float64`, `decimal`, `date`, `timestamp*` | the same |
| `int128`, `uint128` | `decimal256(39, 0)`, since Arrow has no such integers |
| `varchar`, `json` | `utf8_view` |
| `blob`, `geometry` (as WKB) | `binary_view` |
| `time`, `time_ns` | `time64` |
| `timetz` | `time64` in UTC |
| `interval` | `interval` |
| `uuid` | `fixed_size_binary(16)` |
| `variant` | a struct of the binary `metadata` and `value`, see [arrow-variant](https://github.com/arrow-cr/arrow-variant) |
| `struct`, `list`, `map` | the same |

Metadata of the `Arrow::Field` tells types apart that Arrow stores alike. `SQL::ColumnTypes.metadata("uuid")` gives it, and the extension types `arrow.json`, `arrow.uuid`, `geoarrow.wkb` and `arrow.parquet.variant` are understood.

```crystal
types = Arrow::DuckLake::SQL::ColumnTypes
key = Arrow::Field.new("key", types.to_arrow("uuid"), metadata: types.metadata("uuid"))
```

Predicates name fields of structs by their path, such as `Arrow::Predicate.eq("customer.city", "Oslo")`.

### Encryption

`encrypted: true` creates a lake whose data files are encrypted like those of DuckDB's `ENCRYPTED`: AES-256-GCM of Parquet's modular encryption, with a key per file that the catalog database holds. Protect that database: it has all keys, and also the statistics and the rows that are kept in it, in plain form. DuckDB and this shard read each other's files. Other Parquet readers may not, since DuckDB leaves the additional authenticated data of the format out. Position deletes are always written to Parquet files there, and `add_files` is refused, as in DuckDB. Deletion vectors (Puffin) are never encrypted by the specification, and are read as such.

The catalog has one key per file and nothing else about its encryption, so files whose columns have keys of their own, or that need an AAD prefix from outside, cannot belong to a lake. They raise `Arrow::UnsupportedError`. To read or write such files, use `require "arrow-parquet/encryption"` directly.

### Upkeep

`merge_adjacent_files`, `rewrite_data_files`, `flush_inlined_data`, `expire_snapshots`, `cleanup_old_files` and `delete_orphaned_files` do what the functions of the same names do in DuckDB, and `checkpoint` runs them all. Unlike DuckDB, `delete_orphaned_files` leaves files alone that are neither directly in the data path nor below the directory of a table that the catalog has, since they can belong to another lake. Files stay for two days after the last snapshot with them expired, unless the option `delete_older_than` or an argument says otherwise. Tables with the option `auto_compact` set to `false` are not merged, rewritten or flushed, and files that no table knows stay if it is `false` for the whole lake.

### Versions

New catalogs have version 1.1, which DuckDB 2.0 reads. Version 1.0 is read and written as it is. Older ones, from 0.1 on, need `migrate: true`, which upgrades them; older clients cannot open them afterwards.

### Limits

- Parquet has intervals of whole milliseconds that are not negative. Others are refused; DuckDB refuses negative ones and drops fractions of a millisecond.
- DuckDB writes 128-bit integers to Parquet as `DOUBLE`, so it loses digits. Files written here have all digits, and DuckDB reads them.
- DuckDB cannot write a `VARIANT` inside another type to files.
- A lake with DuckLake 1.0 cannot have columns of type `null` or `timestamptz_ns`.

## Object stores

Data files go to the local file system unless `store:` gives another `ObjectStore`. The `object-store` shard has no store that signs requests, so **for S3, GCS or Azure you must supply the store**: a class that includes `ObjectStore`, and signs what it sends (for S3 with AWS Signature Version 4). `HttpObjectStore` is enough only for servers that take a fixed header such as a bearer token, and it does not understand how S3 lists objects.

| Method | Needed for | What it must do |
|---|---|---|
| `get(path)` | everything | Return the object, or raise `ObjectStore::NotFoundError` for a missing one. |
| `get_range(path, offset, length)` | reading | Send a `Range` request. The default fetches the whole object each time. Return fewer bytes at the end of the object. |
| `head_size(path)` | reading, `add_files` | Send a `HEAD` request. The default fetches the whole object. |
| `put(path, data)` | writing | Return only once the object is complete and others can read it. Nobody may see a part of it. |
| `delete(path)` | upkeep, failed writes | Ignore a missing object. |
| `list(prefix)` | `delete_orphaned_files`, JSON catalogs | Return all keys with the prefix, in order, over all pages of the answer. They must begin with `prefix` as it was given. |
| `head(path)` | `delete_orphaned_files` | Fill in `last_modified`. Without it, no file counts as old, unless `older_than` is in the future. |
| `put_if_absent(path, data)` | **JSON catalogs** | Create the object in one step, with `If-None-Match: *` on S3, and return `false` if it exists. The default checks first and writes then, which **loses commits** when several processes write. |
| `exists?(path)` | JSON catalogs, migration | Send a `HEAD` request. |

- Raise `ObjectStore::Error` or `IO::Error` for all other failures, after retrying what is worth it. Both become `StorageError`.
- Scans call the store from several fibers at once, and with `-Dexecution_context` from several threads.
- Paths are keys without the bucket. For `data_path: "s3://bucket/lake/"` the store gets `lake/main/events/...`; the scheme and the bucket stay in the catalog, where DuckDB needs them. Give `store_root:` if the keys begin elsewhere, such as `store_root: "https://host/container/"`.

```crystal
store = MyS3Store.new(bucket: "bucket", region: "eu-north-1", credentials: credentials) # your class
lake = Arrow::DuckLake.open_postgres("postgres://user@host/lake", data_path: "s3://bucket/lake/", store: store)
```

## Migrating a JSON catalog

```crystal
json = Arrow::DuckLake::Catalog.open(ObjectStore::LocalObjectStore.new("/data"), "lake")
lake = Arrow::DuckLake.migrate_to_sqlite(json, "/data/lake.sqlite")
```

This keeps every snapshot, schema change and delete, or changes nothing if it fails. `migrate_to_postgres` does the same. Stop the writers first. Data files are not copied but shared by both catalogs, so do not change the lake through the JSON catalog afterwards. For stores other than the local file system pass `store_root: "s3://bucket/"`, so that other clients find the files.

## JSON catalogs

`DuckLake::Catalog` keeps DuckLake's metadata as JSON files in an `ObjectStore`, or in memory with `MemoryMetadataStore`. No other DuckLake client can open it. It supports `append`, `overwrite`, positional delete files, schema changes, time travel, `expire_snapshots` and `delete_orphaned_files`, with the same scan interface as SQL catalogs.

```crystal
require "arrow-ducklake"

catalog = Arrow::DuckLake::Catalog.open(ObjectStore::MemoryObjectStore.new, "warehouse")
catalog.create_schema("analytics")
table = catalog.create_table("analytics", "sales", schema)
```

- Every commit creates the next `ducklake_metadata.v<N>.json` with `put_if_absent`. Several processes can write to one catalog: whoever loses a race repeats its transaction on the newer state.
- A version holds what changed since an earlier one, and now and then the whole catalog, so the cost of a commit grows only slowly with the lake. Releases before this one cannot read such versions and refuse to open the catalog; catalogs that they wrote stay readable.
- `ducklake_metadata.json` points at a recent version. Older single-file catalogs are taken over on their first commit.
- Superseded versions shrink to small marker files. Do not delete them, or a stale writer could reuse their number.
- `Catalog#reload` or `Table#refresh` shows commits of other processes.
- A write raises `ConflictError` if the table's columns changed, or if the data file of a position delete was removed, in the meantime.
- A writer that is killed can leave files that no version names, or `*.tmp.*` files. `delete_orphaned_files` removes those that are older than two days.

## Testing

```bash
crystal tool format --check src spec
crystal spec
crystal spec -Dexecution_context
crystal spec --release -Darrow_gc_stress # finds buffers used after they were garbage-collected
```

The specs for PostgreSQL need a server: set `DUCKLAKE_POSTGRES_URL` to the URL of a database in which they can create schemas.

`spec/fixtures` has catalogs that DuckDB wrote, and encrypted Parquet files of pyarrow. Those of older versions come from the tests of [duckdb/ducklake](https://github.com/duckdb/ducklake) (MIT).

## License

MIT
