# ducklake-dataframe

A pure-Python [Polars](https://pola.rs/), [Pandas](https://pandas.pydata.org/), and [PySpark](https://spark.apache.org/docs/latest/api/python/) integration for [DuckLake](https://ducklake.select/) catalogs — both read and write.

Reads and writes DuckLake metadata directly from SQLite or PostgreSQL (no DuckDB runtime dependency) and scans the underlying Parquet data files through each engine's native reader. With Polars you get lazy evaluation, predicate pushdown, projection pushdown, file pruning, and all Polars optimizations out of the box. With Pandas you get familiar DataFrame ergonomics. With PySpark you get distributed reads and writes.

> ⚠️ **This project is a proof of concept.** It was written by [Claude Code](https://docs.anthropic.com/en/docs/build-with-claude/claude-code/overview) (Anthropic's AI coding agent). It is not intended for production use.

> 📖 **Canonical docs:** the authoritative reference lives in the repo's [`docs/`](https://github.com/pdet/ducklake-dataframe/tree/main/docs) directory (also published via mkdocs). The wiki is a companion with longer-form examples and per-engine narrative — when in doubt, the docs are the source of truth.

## Quick Links

| Page | Description | Canonical doc |
|------|-------------|---------------|
| [[Architecture]] | Module structure, data flow, metadata schema | — |
| [[API Reference]] | Quick function index for `ducklake_polars` | [`docs/api.md`](https://github.com/pdet/ducklake-dataframe/blob/main/docs/api.md) |
| [[Configuration]] | Backends, inlining, partitioning, catalog options | [`docs/backends.md`](https://github.com/pdet/ducklake-dataframe/blob/main/docs/backends.md), [`docs/object-storage.md`](https://github.com/pdet/ducklake-dataframe/blob/main/docs/object-storage.md), [`docs/concurrency.md`](https://github.com/pdet/ducklake-dataframe/blob/main/docs/concurrency.md) |
| [[Examples]] | Code examples for every feature | [`docs/index.md`](https://github.com/pdet/ducklake-dataframe/blob/main/docs/index.md), [`docs/time-travel.md`](https://github.com/pdet/ducklake-dataframe/blob/main/docs/time-travel.md) |
| [[DuckDB Interop]] | Cross-tool patterns, column mapping | [`docs/backends.md`](https://github.com/pdet/ducklake-dataframe/blob/main/docs/backends.md) |
| [[PySpark]] | PySpark integration walk-through | [`docs/api.md` → `ducklake_pyspark`](https://github.com/pdet/ducklake-dataframe/blob/main/docs/api.md#ducklake_pyspark) |
| [[Compatibility]] | Per-wrapper gap matrix vs DuckDB-DuckLake | [`docs/compatibility.md`](https://github.com/pdet/ducklake-dataframe/blob/main/docs/compatibility.md) |

## Installation

```bash
pip install ducklake-dataframe[polars]           # Polars engine
pip install ducklake-dataframe[pandas]           # Pandas engine
pip install ducklake-dataframe[pyspark]          # PySpark engine
pip install ducklake-dataframe[polars,postgres]  # Polars + PostgreSQL catalog
pip install ducklake-dataframe[all]              # Everything
```

**Dependencies:**
- `pyarrow >= 10.0` (core dependency)
- `polars >= 1.0`, `pandas >= 1.5`, `pyspark >= 3.4` (install at least one)
- `sqlite3` (Python stdlib — for SQLite catalogs)
- `psycopg2` (optional — for PostgreSQL catalogs)

## Quick Start

### Reading

```python
import polars as pl
from ducklake_polars import scan_ducklake, read_ducklake

# Lazy scan (recommended)
lf = scan_ducklake("catalog.ducklake", "my_table")
result = lf.filter(pl.col("x") > 100).select("x", "y").collect()

# Eager read
df = read_ducklake("catalog.ducklake", "my_table")

# Time travel
df = read_ducklake("catalog.ducklake", "my_table", snapshot_version=3)
```

### Writing

```python
from ducklake_polars import write_ducklake

df = pl.DataFrame({"id": [1, 2, 3], "name": ["Alice", "Bob", "Carol"]})
write_ducklake(df, "catalog.ducklake", "users", mode="append")
```

### DDL

```python
from ducklake_polars import create_ducklake_table, alter_ducklake_add_column

create_ducklake_table("catalog.ducklake", "events", {"ts": pl.Datetime("us"), "value": pl.Float64})
alter_ducklake_add_column("catalog.ducklake", "events", "region", pl.String)
```

### Catalog Inspection

```python
from ducklake_polars import DuckLakeCatalog

catalog = DuckLakeCatalog("catalog.ducklake")
catalog.snapshots()
catalog.table_info()
catalog.table_changes("users", start_version=1, end_version=5)
```

## Feature Summary

### Read Path
- Lazy and eager reads with full Polars optimization
- Predicate, projection pushdown and file pruning via column statistics
- Time travel by snapshot version or timestamp
- Iceberg-compatible positional delete file handling
- Schema evolution (ADD/DROP/RENAME COLUMN)
- Inlined data reads (small tables stored in catalog metadata)
- Partition pruning for identity-transform partitions
- Change data capture (`read_ducklake_changes`)

### Write Path
- INSERT (append, overwrite, error-on-exists)
- DELETE (predicate-based with position-delete files)
- UPDATE (atomic delete + insert)
- MERGE (upsert with configurable matched/unmatched behavior)
- CREATE TABLE AS (single-snapshot table + data)
- ADD FILES (register existing Parquet files)
- Data inlining (small inserts stored in catalog metadata)
- Partitioned writes (Hive-style directory layout)
- Schema evolution on write (`schema_evolution="merge"`)
- Streaming ingestion (`DuckLakeStreamWriter`)
- Optimistic concurrency control with automatic retry

### DDL
- CREATE/DROP TABLE, CREATE/DROP SCHEMA
- ADD/DROP/RENAME COLUMN
- SET TYPE, SET PARTITIONED BY, SET/RESET SORTED BY
- CREATE/DROP VIEW with OR REPLACE
- RENAME TABLE
- Tags (key-value metadata on tables and columns)

### Catalog Inspection
- Snapshot history, change data feed
- Per-table storage statistics
- File listing, schema/table enumeration
- Standalone functions: `list_schemas`, `list_tables`, `list_views`, `list_snapshots`, `catalog_info`

### Maintenance
- `expire_snapshots` — metadata cleanup
- `vacuum_ducklake` — orphaned Parquet file deletion
- `rewrite_data_files_ducklake` — compact data files and apply pending deletes
- `merge_adjacent_files_ducklake` — lightweight compaction (v1.0+; Polars / Pandas only)
- `cleanup_old_files_ducklake` — drain the deletion queue from compaction
- `delete_orphaned_files_ducklake` — filesystem scan for unreferenced files
- `migrate_catalog` — bring a v0.3 / v0.4 catalog up to v1.0 in place
- `set_ducklake_option`, `create_ducklake_macro`, `drop_ducklake_macro` — v1.0 catalog options & macros (Polars / Pandas only)
- `DuckLakeStreamWriter` — buffered micro-batch ingestion (Polars / Pandas only)

### Backends
- SQLite (zero-dependency, via Python stdlib)
- PostgreSQL (via psycopg2)
- Full DuckDB interoperability — new catalogs default to format **v1.0**; **v0.3** / **v0.4** catalogs are read-compatible and can be migrated in place via `migrate_catalog(path)`

## Compatibility with DuckDB-DuckLake

ducklake-dataframe is a **subset** of DuckDB's native DuckLake extension — see [[Compatibility]] (or [`docs/compatibility.md`](https://github.com/pdet/ducklake-dataframe/blob/main/docs/compatibility.md)) for the per-wrapper gap matrix. Notable engine-wide gaps: encrypted Parquet, `bucket()` / `truncate()` partition transforms, expression sort keys, multi-statement transactions, and `flush_inlined_data` / `CHECKPOINT` bundled maintenance.
