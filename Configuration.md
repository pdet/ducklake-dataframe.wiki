# Configuration

## Backends

### SQLite (default)

Zero-dependency — uses Python's built-in `sqlite3`.

```python
# File path (relative or absolute)
df = read_ducklake("catalog.ducklake", "users")
df = read_ducklake("/path/to/catalog.db", "users")
```

The catalog file must already exist and be initialized by DuckDB's DuckLake extension.

### PostgreSQL

Requires the `postgres` extra:

```bash
pip install ducklake-polars[postgres]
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

**Important:** ducklake-polars cannot create the initial metadata schema. The catalog must be initialized by DuckDB first:

```python
import duckdb

con = duckdb.connect()
con.execute("INSTALL ducklake; LOAD ducklake")

# SQLite
con.execute("ATTACH 'ducklake:sqlite:catalog.ducklake' AS lake (DATA_PATH 'data/')")

# PostgreSQL
con.execute("ATTACH 'ducklake:postgresql://user:pass@localhost/mydb' AS lake (DATA_PATH 'data/')")

con.close()
```

After initialization, ducklake-polars can read and write freely.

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
1. If `len(df) <= data_inlining_row_limit`, rows are inserted into a `ducklake_inlined_data_{table_id}_{schema_version}` table in the catalog database
2. Each inlined row gets a `row_id`, `begin_snapshot`, and `end_snapshot`
3. When the total inlined rows exceed the limit on a subsequent insert, all inlined data is flushed to a Parquet file
4. Deletes on inlined data set `end_snapshot` instead of creating position-delete files

**When to use inlining:**
- Frequent small inserts (< 100 rows)
- Append-heavy workloads with small batches
- When you want to avoid Parquet file proliferation

**Default:** `0` (disabled) — all inserts write Parquet files.

## Partitioning

Set identity-transform partitioning on a table:

```python
from ducklake_polars import alter_ducklake_set_partitioned_by

alter_ducklake_set_partitioned_by("catalog.ducklake", "events", ["region", "date"])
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
- Only identity-transform partitions (no year/month/day/bucket transforms)
- Partition columns must already exist in the table
- Cannot unset partitioning once set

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

## Type Mapping

See the [type mapping table in the README](https://github.com/pdet/ducklake-polars#supported-data-types) for the complete DuckDB ↔ Polars type correspondence.

Key notes:
- `TIMESTAMP_S` is stored as microseconds in Parquet by DuckDB
- `UUID` and `JSON` are stored as `Binary` in Parquet
- `HUGEINT`/`UHUGEINT` are written as Float64 by DuckDB (precision loss)
- `MAP(K,V)` → `List(Struct(key, value))` due to Polars Parquet reader behavior
- Compound types (LIST, STRUCT, MAP) use parent-child column hierarchy in the catalog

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

On conflict, `TransactionConflictError` is raised (from `ducklake_core._writer`).

## Schema Evolution on Write

When appending data with new columns:

```python
write_ducklake(df, "catalog.ducklake", "users", mode="append",
    schema_evolution="merge")  # auto-add new columns (existing rows get NULL)
```

Modes:
- `"strict"` (default): fail if DataFrame schema doesn't match table
- `"merge"`: auto-add new columns from the DataFrame to the table

## Data File Compaction

After many small writes, compact data files:

```python
from ducklake_polars import rewrite_data_files_ducklake

new_snap_id = rewrite_data_files_ducklake("catalog.ducklake", "events")
```

This reads all data files, applies pending position-delete files, and writes a single new Parquet file.
