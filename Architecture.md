# Architecture

> 📖 The architecture overview also appears in [`docs/index.md`](https://github.com/pdet/ducklake-dataframe/blob/main/docs/index.md). For per-wrapper feature gaps see [[Compatibility]] / [`docs/compatibility.md`](https://github.com/pdet/ducklake-dataframe/blob/main/docs/compatibility.md).

## Module Map

```
src/
├── ducklake_core/             Shared engine — Arrow-based internals (no engine dependency)
│   ├── _backend.py            Backend adapters (SQLite, PostgreSQL)
│   ├── _bootstrap.py          Bootstraps a fresh v1.0 catalog (no DuckDB needed)
│   ├── _catalog.py            Metadata reader — snapshots, tables, columns, files, stats
│   ├── _catalog_api.py        DuckLakeCatalog inspection class (returns pa.Table)
│   ├── _migration.py          v0.3 / v0.4 → v1.0 in-place migration
│   ├── _schema.py             DuckDB type ↔ Arrow type mapping
│   ├── _storage.py            fsspec-backed local + cloud object storage
│   ├── _union.py              UNION-type detection / UnsupportedUnionTypeError
│   └── _writer.py             Catalog writer — DDL, DML, OCC, maintenance
├── ducklake_polars/           Polars wrapper
│   ├── __init__.py            Public API (50+ symbols incl. DuckLakeStreamWriter, scan_ducklake_changes)
│   ├── _catalog_api.py        DuckLakeCatalog returning pl.DataFrame
│   ├── _dataset.py            PythonDatasetProvider — lazy scan_parquet bridge
│   ├── _schema.py             DuckDB type → Polars type mapping
│   ├── _stats.py              Column statistics for Polars file pruning
│   └── _writer.py             Polars-specific write helpers
├── ducklake_pandas/           Pandas wrapper
│   ├── __init__.py            Public API (read/write/DDL/DML/streaming, eager only)
│   ├── _catalog_api.py        DuckLakeCatalog returning pd.DataFrame
│   └── _writer.py             Pandas-specific write helpers
└── ducklake_pyspark/          PySpark wrapper
    ├── __init__.py            Public API (~39 symbols; subset — see Compatibility)
    ├── _ddl.py                DDL + maintenance + catalog read helpers
    └── _writer.py             PySpark ↔ Arrow conversion
```

## Data Flow

The diagrams below describe the Polars read/write paths because Polars is the most fully-featured wrapper. The Pandas wrapper has the same shape but is eager (no `PythonDatasetProvider` integration); the PySpark wrapper hands off to Spark's native Parquet reader after resolving the file list and applying delete files via the shared `ducklake_core` catalog reader.

### Read Path

```
User calls scan_ducklake("catalog.ducklake", "users")
    │
    ▼
__init__.py: Creates DuckLakeDataset, wraps in PyLazyFrame
    │
    ▼
_dataset.py: DuckLakeDataset (implements Polars PythonDatasetProvider)
    │
    ├── schema()        → reads column definitions from catalog
    ├── get_metadata()  → returns file-level statistics for file pruning
    └── get_source()    → returns scan plan per file (Parquet paths + slices)
        │
        ├── _catalog.py reads: snapshots, tables, columns, data files,
        │   delete files, partition values, column stats, inlined data
        │
        ├── _stats.py: converts DuckLake min/max stats → Polars Statistics
        │
        └── _schema.py: maps DuckDB types → Polars types (recursive for
            LIST, STRUCT, MAP hierarchies)
    │
    ▼
Polars engine: applies predicate/projection pushdown, reads Parquet files
    │
    ├── For each data file: reads Parquet, applies delete file positions
    ├── For inlined data: reads from catalog SQL, writes temp Parquet
    └── Reconciles column renames across schema versions
```

### Write Path

```
User calls write_ducklake(df, "catalog.ducklake", "users", mode="append")
    │
    ▼
__init__.py: Creates DuckLakeCatalogWriter context manager
    │
    ▼
_writer.py: DuckLakeCatalogWriter
    │
    ├── _get_latest_snapshot()   → reads current catalog state
    ├── _create_new_snapshot()   → allocates snapshot_id, increments counters
    ├── _write_parquet_file()    → writes data to Parquet, records in catalog
    │   ├── Computes column-level min/max statistics
    │   ├── Handles partitioned writes (one file per partition value combo)
    │   └── Handles data inlining (stores rows in SQL instead of Parquet)
    └── Records snapshot_changes for change data feed
    │
    ▼
_backend.py: executes SQL against SQLite or PostgreSQL
```

## Backend Adapters

The `_backend.py` module provides a unified interface for both backends:

### SQLiteBackend
- Uses Python's built-in `sqlite3`
- `connect()` opens read-only (`?mode=ro` URI)
- `connect_writable()` opens read-write
- Placeholder: `?`
- Booleans: accepts Python `True`/`False` (stored as `1`/`0`)

### PostgreSQLBackend
- Uses `psycopg2` (optional dependency)
- `_PsycopgConnectionWrapper` provides sqlite3-compatible `.execute()` interface
- Read connections: `readonly=True, autocommit=True`
- Write connections: `autocommit=False` (caller manages transactions)
- Placeholder: `%s`
- Booleans: requires native `BOOLEAN` type

### Auto-detection
`create_backend(path)` detects the backend from the connection string:
- Starts with `postgresql://` or `postgres://` → PostgreSQL
- Contains `host=` or `dbname=` (libpq key-value) → PostgreSQL
- Everything else → SQLite file path

## DuckLake Metadata Schema

The catalog database (SQLite or PostgreSQL) contains these tables. They are bootstrapped by `ducklake_core/_bootstrap.py` on the first write to a fresh catalog, and are byte-compatible with the schema DuckDB's DuckLake extension creates — either tool can initialise the catalog (see [[DuckDB Interop]]).

### Core Tables

| Table | Purpose |
|-------|---------|
| `ducklake_snapshot` | Snapshot history — `snapshot_id`, `schema_version`, `snapshot_time` |
| `ducklake_snapshot_changes` | Per-snapshot change log — which tables/schemas were affected |
| `ducklake_table` | Table registry — `table_id`, `table_name`, `schema_id`, `begin/end_snapshot` |
| `ducklake_schema` | Schema registry — `schema_id`, `schema_name`, `begin/end_snapshot` |
| `ducklake_column` | Column definitions — `column_id`, `column_name`, `column_type`, `parent_column` |
| `ducklake_column_history` | Column lifecycle — `begin/end_snapshot` per column, tracks ADD/DROP/RENAME |
| `ducklake_column_mapping` | Column mapping type — fixed to `map_by_name` (no field-id-based mapping) |

### Data Files

| Table | Purpose |
|-------|---------|
| `ducklake_data_file` | Parquet data files — `file_id`, `file_name`, `row_count`, `file_size_bytes` |
| `ducklake_delete_file` | Position-delete files — references rows to exclude from data files |
| `ducklake_file_column_statistics` | Per-column min/max stats per file — enables file pruning |
| `ducklake_partition_column` | Partition key definitions — which columns are partition keys |
| `ducklake_file_partition_value` | Per-file partition values — enables partition pruning |

### Data Inlining

| Table | Purpose |
|-------|---------|
| `ducklake_inlined_data_tables` | Registry of tables using inlined storage |
| `ducklake_inlined_data_{table_id}_{schema_version}` | Dynamic tables containing inlined row data with `row_id`, `begin_snapshot`, `end_snapshot`, plus data columns |

### Views

| Table | Purpose |
|-------|---------|
| `ducklake_view` | View definitions — `view_id`, `view_name`, `sql`, `schema_id`, `begin/end_snapshot` |

### Catalog Metadata

| Table | Purpose |
|-------|---------|
| `ducklake_catalog` | Global counters — `next_catalog_id`, `next_file_id` |
| `ducklake_name_mapping` | Tracks column renames for Parquet file reconciliation |
| `ducklake_options` | Key-value catalog options |
| `ducklake_tag` | Snapshot tags/labels |

## Polars Integration: PythonDatasetProvider

The core of the read path is `DuckLakeDataset` in `_dataset.py`, which implements Polars' private `PythonDatasetProvider` interface. This is the same interface Polars uses internally for custom data sources.

### Key Methods

**`schema()`** — Returns the Polars schema for the table at the requested snapshot. Walks the column hierarchy to resolve compound types (LIST, STRUCT, MAP).

**`get_metadata(columns, n_rows)`** — Returns file-level statistics (min/max per column per file) that Polars uses for file pruning. Statistics are read from `ducklake_file_column_statistics` and converted to Polars' internal `Statistics` format.

**`get_source(projections, predicates, n_rows, batch_size)`** — Returns the scan plan: a list of `(path, scan_fn)` pairs. For each data file, it returns the Parquet path and a scan function that:
1. Reads the Parquet file with the requested columns
2. Applies any delete files (anti-join on row position)
3. Handles column renames (old Parquet files have old column names)

**Inlined data handling:** When a table has inlined rows, the dataset creates a temporary Parquet file from the SQL rows, registers it for cleanup via `atexit`, and includes it in the scan plan.

## Column Mapping: `map_by_name`

DuckLake supports multiple column mapping strategies. ducklake-dataframe uses `map_by_name` exclusively:

- Parquet files are matched to catalog columns **by column name** (not by field_id).
- Each engine's native Parquet writer (Polars / PyArrow / Spark) can be used without rewriting field-id metadata.
- Column renames are tracked in `ducklake_name_mapping` — when reading old files, the dataset knows to look for the old column name.

This is set via `ducklake_column_mapping` with `mapping_type = 'map_by_name'` in the catalog. DuckDB-DuckLake's field-id-based mapping is not implemented in the dataframe wrappers — see [[Compatibility]].

## Schema Evolution

Schema evolution is tracked through the `ducklake_column_history` table:

- **ADD COLUMN**: New `column_id` with `begin_snapshot = current`. Old Parquet files don't have this column — readers fill with `null` (or the specified `default=`).
- **DROP COLUMN**: `end_snapshot` set on the column history entry. Column is excluded from schema at newer snapshots.
- **RENAME COLUMN**: Old column history entry gets `end_snapshot`, new entry created with new name but same `column_id`. A `ducklake_name_mapping` entry records old→new for reading old Parquet files.
- **SET TYPE**: Tracked in `ducklake_column_history`; old files keep their original Parquet type and the reader casts to the new type on the fly.

## Constraints

- New catalogs are bootstrapped by `ducklake_core` itself at format **v1.0** — no DuckDB runtime is required for catalog creation. v0.3 / v0.4 catalogs can be migrated via `migrate_catalog(path)`.
- Partition transforms supported: `identity`, `year`, `month`, `day`, `hour`. DuckDB-DuckLake's `bucket(N, col)` and `truncate(N, col)` are **not** supported — see [[Compatibility]].
- `map_by_name` column mapping only (no field_id-based mapping).
- Concurrent writes are coordinated via OCC with retry (`max_retries=`, `retry_wait_ms=`, `retry_backoff=` on every write entry point) — SQLite serialises writers via filesystem locking + WAL; PostgreSQL relies on MVCC.
- PostgreSQL catalogs require `psycopg2` (not `asyncpg` or other drivers).
- Multi-statement / multi-table transactions are not exposed — every public function commits its own snapshot.
