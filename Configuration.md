# Configuration

> 📖 **Canonical references:** [`docs/backends.md`](https://github.com/pdet/ducklake-dataframe/blob/main/docs/backends.md) (catalog backends), [`docs/object-storage.md`](https://github.com/pdet/ducklake-dataframe/blob/main/docs/object-storage.md) (S3 / GCS / Azure), [`docs/concurrency.md`](https://github.com/pdet/ducklake-dataframe/blob/main/docs/concurrency.md) (OCC / retries). This wiki page is a one-stop summary; details and edge cases live in those docs.

## Backends

### SQLite (default)

Zero-dependency — uses Python's built-in `sqlite3`. SQLite catalogs are auto-flipped to WAL mode on first write.

```python
# File path (relative or absolute)
df = read_ducklake("catalog.ducklake", "users")
df = read_ducklake("/path/to/catalog.db", "users")
```

If the file does not exist, `ducklake_core` bootstraps a fresh v1.0 catalog on the first write — DuckDB is **not** required for catalog initialization.

### PostgreSQL

Requires the `postgres` extra:

```bash
pip install ducklake-dataframe[polars,postgres]
# or with another engine
pip install ducklake-dataframe[pandas,postgres]
pip install ducklake-dataframe[pyspark,postgres]
```

```python
# Connection string
df = read_ducklake("postgresql://user:pass@localhost:5432/mydb", "users")

# libpq key-value format also works
df = read_ducklake("host=localhost dbname=mydb user=admin", "users")
```

**Auto-detection rules:**
- Starts with `postgresql://` or `postgres://` → PostgreSQL
- Contains `host=` or `dbname=` → PostgreSQL
- Everything else → SQLite file path

### Catalog Initialization

ducklake-dataframe bootstraps a fresh **v1.0** catalog automatically on the first write — DuckDB is no longer required to create the metadata schema. You can also create a catalog by writing a DataFrame directly:

```python
from ducklake_polars import write_ducklake
write_ducklake(df, "catalog.ducklake", "users", mode="error")  # bootstraps the catalog if missing
```

If you have an older catalog (format v0.3 / v0.4 from a pre-v1.0 DuckDB-ducklake build), bring it up to v1.0 in place:

```python
from ducklake_polars import migrate_catalog  # also re-exported from ducklake_pandas / ducklake_pyspark
new_version = migrate_catalog("legacy.ducklake")  # idempotent
```

The catalog is also fully interoperable with DuckDB — see [[DuckDB Interop]] for the bidirectional patterns.

## Data Path

DuckLake stores the data directory path in the catalog. You can override it at runtime:

```python
# Catalog was created with DATA_PATH 'data/' but files moved to '/mnt/storage/data/'
df = read_ducklake("catalog.ducklake", "users", data_path="/mnt/storage/data/")

# Same for writes
write_ducklake(df, "catalog.ducklake", "users", mode="append", data_path="/mnt/storage/data/")
```

This is useful when:
- The catalog file has been moved to a different location
- Data files are on a different mount/volume
- You're accessing the same catalog from different machines

## Data Inlining

Small inserts can be stored directly in the catalog database instead of writing Parquet files. This avoids creating tiny Parquet files for small writes.

```python
# Enable inlining for inserts with ≤ 20 rows
write_ducklake(df, "catalog.ducklake", "users", mode="append", data_inlining_row_limit=20)
```

**How it works:**
1. If `len(df) <= data_inlining_row_limit`, rows are inserted into a `ducklake_inlined_data_{table_id}_{schema_version}` table in the catalog database.
2. Each inlined row gets a `row_id`, `begin_snapshot`, and `end_snapshot`.
3. Reads transparently union inlined rows with Parquet data files.
4. Deletes on inlined data set `end_snapshot` instead of creating position-delete files.

**Flushing:** ducklake-dataframe does **not** auto-flush inlined data to Parquet when the row count crosses the threshold — flushing happens on `mode="overwrite"` writes. DuckDB-DuckLake's `flush_inlined_data` / `CHECKPOINT` bundled maintenance is not yet exposed; see [[Compatibility]].

**When to use inlining:**
- Frequent small inserts (< 100 rows)
- Append-heavy workloads with small batches
- When you want to avoid Parquet file proliferation

**Default:** `0` (disabled) — all inserts write Parquet files.

## Partitioning

Set partitioning on a table — pass either a list of column names (each gets the `identity` transform) or a list of `(column, transform)` tuples:

```python
from ducklake_polars import alter_ducklake_set_partitioned_by

# Identity transforms on each column
alter_ducklake_set_partitioned_by("catalog.ducklake", "events", ["region", "date"])

# Mixed transforms — year/month/day/hour require a date or timestamp column
alter_ducklake_set_partitioned_by(
    "catalog.ducklake", "events",
    [("region", "identity"), ("ts", "month")],
)
```

After partitioning is set, inserts automatically write one Parquet file per unique combination of partition values using Hive-style directory layout:

```
data/
  events/
    region=us/date=2025-01-15/
      00000000-...-.parquet
    region=eu/date=2025-01-15/
      00000000-...-.parquet
```

**Partition pruning:** When reading, if your predicate filters on partition columns, files for non-matching partitions are skipped entirely.

**Limitations:**
- Supported transforms: `identity`, `year`, `month`, `day`, `hour`. DuckDB-DuckLake's `bucket(N, col)` and `truncate(N, col)` are **not** supported — see [[Compatibility]].
- Partition columns must already exist in the table.

## Commit Metadata

Every write operation can record author and commit message in the snapshot:

```python
write_ducklake(
    df, "catalog.ducklake", "users",
    mode="append",
    author="data-pipeline",
    commit_message="Daily user import from CRM"
)

alter_ducklake_add_column(
    "catalog.ducklake", "users", "email", pl.String,
    author="admin",
    commit_message="Adding email column for notifications feature"
)
```

These are stored in `ducklake_snapshot_changes` and visible through the `DuckLakeCatalog.snapshots()` API and DuckDB's `ducklake_snapshots()` function.

## Snapshot Management

### Expire Old Snapshots

```python
from ducklake_polars import expire_snapshots

# Keep only the last 10 snapshots
expired_count = expire_snapshots("catalog.ducklake", keep_last_n=10)

# Or expire everything before snapshot 50
expired_count = expire_snapshots("catalog.ducklake", older_than_snapshot=50)
```

This removes:
- Snapshot rows from `ducklake_snapshot`
- Change entries from `ducklake_snapshot_changes`
- Data file, delete file, stats, and partition value entries whose `end_snapshot` falls in the expired range

**Note:** This is metadata-only cleanup. The actual Parquet files remain on disk.

### Vacuum (Delete Orphaned Files)

```python
from ducklake_polars import vacuum_ducklake

# Delete Parquet files not referenced by any catalog entry
deleted_count = vacuum_ducklake("catalog.ducklake")
```

Run `expire_snapshots` first, then `vacuum_ducklake` to reclaim disk space.

### Compaction

| Function | Polars | Pandas | PySpark | Notes |
|---|:-:|:-:|:-:|---|
| `rewrite_data_files_ducklake` | ✅ | ✅ | ✅ | Heavy: rewrites all of a table's data files and applies pending positional deletes. |
| `merge_adjacent_files_ducklake` | ✅ | ✅ | ❌ | Lightweight (DuckLake v1.0+): merges already-adjacent small files within a partition. Schedules retired source files for deletion. |
| `cleanup_old_files_ducklake` | ✅ | ✅ | ❌ | Drains the deletion queue populated by compaction (`older_than=` cutoff, defaults to *now*). |
| `delete_orphaned_files_ducklake` | ✅ | ✅ | ❌ | Filesystem scan — supports `dry_run=True`. |

## Type Mapping

See the [type mapping table in the README](https://github.com/pdet/ducklake-dataframe#data-types) for the complete DuckDB ↔ Polars type correspondence.

Key notes:
- `TIMESTAMP_S` is stored as microseconds in Parquet by DuckDB
- `UUID` and `JSON` are stored as `Binary` in Parquet
- `HUGEINT`/`UHUGEINT` are written as Float64 by DuckDB (precision loss)
- `MAP(K,V)` reads natively in Pandas / PySpark; **Polars** reads it as `List(Struct(key, value))` (Polars Parquet reader limitation)
- `INTERVAL` is unreadable by the Polars Parquet reader; Pandas (via PyArrow) is fine
- Compound types (LIST, STRUCT, MAP) use parent-child column hierarchy in the catalog
- `UNION` typed columns are not supported — see `UnsupportedUnionTypeError`

For the per-wrapper, per-feature gap matrix versus DuckDB-DuckLake see [[Compatibility]].

## Optimistic Concurrency Control

Write operations use OCC to safely handle concurrent writers. Configurable per-operation:

| Parameter | Default | Description |
|-----------|---------|-------------|
| `max_retries` | `3` | Max transaction-level retries on conflict |
| `retry_wait_ms` | `100` | Initial wait between retries (ms) |
| `retry_backoff` | `2.0` | Exponential backoff multiplier |
| `max_snapshot_retries` | `5` | Max retries on duplicate snapshot ID |
| `snapshot_retry_wait_ms` | `50` | Wait between snapshot-level retries (ms) |

```python
write_ducklake(df, "catalog.ducklake", "users", mode="append",
    max_retries=5, retry_wait_ms=200, retry_backoff=2.0)
```

On conflict, `TransactionConflictError` is raised. It is re-exported from each engine wrapper (`from ducklake_polars import TransactionConflictError`, similarly for `ducklake_pandas` / `ducklake_pyspark`).

## Schema Evolution on Write

When appending data with new columns:

```python
write_ducklake(df, "catalog.ducklake", "users", mode="append",
    schema_evolution="merge")  # auto-add new columns (existing rows get NULL)
```

Modes:
- `"strict"` (default): fail if DataFrame schema doesn't match table
- `"merge"`: auto-add new columns from the DataFrame to the table

## Data file compaction

See the **Compaction** subsection under [Snapshot Management](#compaction) above for the full set: `rewrite_data_files_ducklake`, `merge_adjacent_files_ducklake`, `cleanup_old_files_ducklake`, and `delete_orphaned_files_ducklake`. Quickstart:

```python
from ducklake_polars import rewrite_data_files_ducklake

# Reads all data files, applies pending position-delete files,
# and writes consolidated Parquet files atomically.
new_snap_id = rewrite_data_files_ducklake("catalog.ducklake", "events")
```
