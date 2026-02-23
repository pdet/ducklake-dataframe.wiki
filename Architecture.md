# Architecture

## Module Map

```
src/ducklake_polars/
├── __init__.py        Public API — all 20+ functions and DuckLakeCatalog class
├── _backend.py        Backend adapters (SQLite, PostgreSQL)
├── _catalog.py        Metadata reader — snapshots, tables, columns, files, stats
├── _catalog_api.py    DuckLakeCatalog inspection class (change data feed, etc.)
├── _dataset.py        Polars PythonDatasetProvider — bridges DuckLake → Polars
├── _schema.py         Type mapping: DuckDB ↔ Polars (bidirectional)
├── _stats.py          Column statistics for file pruning
└── _writer.py         Catalog writer — tables, data, DDL, views, maintenance
```

## Data Flow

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

The catalog database (SQLite or PostgreSQL) contains these tables, all created by DuckDB's DuckLake extension during catalog initialization:

### Core Tables

| Table | Purpose |
|-------|---------|
| `ducklake_snapshot` | Snapshot history — `snapshot_id`, `schema_version`, `snapshot_time` |
| `ducklake_snapshot_changes` | Per-snapshot change log — which tables/schemas were affected |
| `ducklake_table` | Table registry — `table_id`, `table_name`, `schema_id`, `begin/end_snapshot` |
| `ducklake_schema` | Schema registry — `schema_id`, `schema_name`, `begin/end_snapshot` |
| `ducklake_column` | Column definitions — `column_id`, `column_name`, `column_type`, `parent_column` |
| `ducklake_column_history` | Column lifecycle — `begin/end_snapshot` per column, tracks ADD/DROP/RENAME |
| `ducklake_column_mapping` | Column mapping type — `map_by_name` (key for pyarrow-free operation) |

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

DuckLake supports multiple column mapping strategies. ducklake-polars uses `map_by_name` exclusively, which means:

- Parquet files are matched to catalog columns **by column name** (not by field_id)
- This eliminates the need for pyarrow (which would be needed to write Parquet with custom field_id metadata)
- Polars' native `write_parquet()` works directly
- Column renames are tracked in `ducklake_name_mapping` — when reading old files, the dataset knows to look for the old column name

This is set via `ducklake_column_mapping` with `mapping_type = 'map_by_name'` in the catalog.

## Schema Evolution

Schema evolution is tracked through the `ducklake_column_history` table:

- **ADD COLUMN**: New `column_id` with `begin_snapshot = current`. Old Parquet files don't have this column — Polars fills with `null`.
- **DROP COLUMN**: `end_snapshot` set on the column history entry. Column is excluded from schema at newer snapshots.
- **RENAME COLUMN**: Old column history entry gets `end_snapshot`, new entry created with new name but same `column_id`. A `ducklake_name_mapping` entry records old→new for reading old Parquet files.

## Constraints

- Catalog must be initialized by DuckDB first (ducklake-polars doesn't create the metadata tables)
- Only identity-transform partitioning is supported (no year/month/day/bucket transforms)
- `map_by_name` column mapping only (no field_id-based mapping)
- No concurrent write safety (single-writer assumption)
- PostgreSQL catalogs require `psycopg2` (not `asyncpg` or other drivers)
