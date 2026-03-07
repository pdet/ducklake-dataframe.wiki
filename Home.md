# ducklake-dataframe

A pure-Python [Polars](https://pola.rs/), [Pandas](https://pandas.pydata.org/), and [PySpark](https://spark.apache.org/docs/latest/api/python/) integration for [DuckLake](https://ducklake.select/) catalogs — both read and write.

Reads and writes DuckLake metadata directly from SQLite or PostgreSQL (no DuckDB runtime dependency) and scans the underlying Parquet data files through each engine's native reader. With Polars you get lazy evaluation, predicate pushdown, projection pushdown, file pruning, and all Polars optimizations out of the box. With Pandas you get familiar DataFrame ergonomics. With PySpark you get distributed reads and writes.

> ⚠️ **This project is a proof of concept.** It was written by [Claude Code](https://docs.anthropic.com/en/docs/build-with-claude/claude-code/overview) (Anthropic's AI coding agent). It is not intended for production use.

## Quick Links

| Page | Description |
|------|-------------|
| [[Architecture]] | Module structure, data flow, metadata schema |
| [[API Reference]] | Complete function signatures and parameters |
| [[Configuration]] | Backends, inlining, partitioning, catalog options |
| [[Examples]] | Code examples for every feature |
| [[DuckDB Interop]] | Cross-tool patterns, column mapping, interop matrix |
| [[PySpark]] | PySpark integration — 35 functions, usage examples |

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

### Backends
- SQLite (zero-dependency, via Python stdlib)
- PostgreSQL (via psycopg2)
- Full DuckDB interoperability (catalog formats v0.3 and v0.4)
