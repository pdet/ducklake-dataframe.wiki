# PySpark Integration

> 📖 **Canonical reference: the `ducklake_pyspark` section of [`docs/api.md`](https://github.com/pdet/ducklake-dataframe/blob/main/docs/api.md#ducklake_pyspark) and the per-wrapper gap matrix in [[Compatibility]] / [`docs/compatibility.md`](https://github.com/pdet/ducklake-dataframe/blob/main/docs/compatibility.md).** This page is a longer-form walkthrough — when signatures diverge between this page and the canonical docs, trust the docs.

The `ducklake_pyspark` module provides a PySpark interface to DuckLake catalogs — read, write, DDL, CDC, maintenance, and catalog inspection. The wrapper exposes ~39 public symbols, but is a **subset** of the Polars / Pandas wrappers — see [[Compatibility]] for what's missing (notably no `DuckLakeCatalog` class, no `DuckLakeStreamWriter`, no `merge_adjacent_files_ducklake` / `cleanup_old_files_ducklake` / `delete_orphaned_files_ducklake`, no macros, no `set_ducklake_option`).

## Installation

```bash
pip install ducklake-dataframe[pyspark]

# With PostgreSQL catalog support
pip install ducklake-dataframe[pyspark,postgres]
```

**Requirements:** `pyspark >= 3.4`, `pyarrow >= 10.0`

## Quick Start

### Reading

```python
from pyspark.sql import SparkSession
from ducklake_pyspark import read_ducklake

spark = SparkSession.builder.getOrCreate()

# Basic read
df = read_ducklake(spark, "catalog.ducklake", "users")
df.show()

# Column selection
df = read_ducklake(spark, "catalog.ducklake", "users", columns=["id", "name"])

# Time travel
df = read_ducklake(spark, "catalog.ducklake", "users", snapshot_version=3)
df = read_ducklake(spark, "catalog.ducklake", "users", snapshot_time="2025-06-15T10:00:00")
```

### Writing

```python
from ducklake_pyspark import write_ducklake

# Create a new table
df = spark.createDataFrame([(1, "Alice"), (2, "Bob")], ["id", "name"])
write_ducklake(df, "catalog.ducklake", "users", mode="error")

# Append
write_ducklake(df, "catalog.ducklake", "users", mode="append")

# Overwrite
write_ducklake(df, "catalog.ducklake", "users", mode="overwrite")

# Schema evolution — auto-add new columns
df2 = spark.createDataFrame([(3, "Carol", "US")], ["id", "name", "region"])
write_ducklake(df2, "catalog.ducklake", "users", mode="append", schema_evolution="merge")
```

### Delete, Update, Merge

```python
from ducklake_pyspark import delete_ducklake, update_ducklake, merge_ducklake

# Delete (predicate is a SQL string)
deleted = delete_ducklake("catalog.ducklake", "users", "id > 10")

# Update — predicate is a SQL string, passed as predicate_sql=
updated = update_ducklake(
    "catalog.ducklake", "users",
    updates={"region": "APAC"},
    predicate_sql="name = 'Eve'",
)

# Merge (upsert)
source = spark.createDataFrame([(1, "Alice2"), (6, "Frank")], ["id", "name"])
rows_updated, rows_inserted = merge_ducklake(
    "catalog.ducklake", "users", source, on="id",
    when_matched_update=True,
    when_not_matched_insert=True,
)
```

### Change Data Capture (CDC)

```python
from ducklake_pyspark import read_ducklake_changes

# Read all changes between snapshots
changes = read_ducklake_changes(
    spark, "catalog.ducklake", "users",
    start_snapshot=1,
    end_snapshot=5,
)
changes.show()
# +---+------+--------+-----------+-----------+
# | id|  name|  region|snapshot_id|change_type|
# +---+------+--------+-----------+-----------+
# |  3| Carol|      US|          2|     insert|
# |  4|  Dave|      EU|          3|     insert|
# +---+------+--------+-----------+-----------+
```

### Table Creation with Schema

```python
from pyspark.sql.types import StructType, StructField, LongType, StringType, DoubleType, TimestampType
from ducklake_pyspark import create_ducklake_table

schema = StructType([
    StructField("id", LongType(), False),
    StructField("name", StringType(), True),
    StructField("score", DoubleType(), True),
    StructField("created_at", TimestampType(), True),
])

create_ducklake_table("catalog.ducklake", "events", schema)
```

### Create Table As (CTAS)

```python
from ducklake_pyspark import create_table_as_ducklake

df = spark.createDataFrame([(1, "Alice", 95.0)], ["id", "name", "score"])
create_table_as_ducklake(df, "catalog.ducklake", "scores")
```

### Register Existing Files

```python
from ducklake_pyspark import add_files_ducklake

# Register existing Parquet files without copying
snap_id = add_files_ducklake(
    "catalog.ducklake", "events",
    file_paths=["/data/events/part-00000.parquet", "/data/events/part-00001.parquet"],
)
```

## DDL Operations

### Schema Management

```python
from ducklake_pyspark import create_ducklake_schema, drop_ducklake_schema

create_ducklake_schema("catalog.ducklake", "analytics")
drop_ducklake_schema("catalog.ducklake", "analytics", cascade=True)
```

### Table Management

```python
from ducklake_pyspark import drop_ducklake_table, rename_ducklake_table

drop_ducklake_table("catalog.ducklake", "old_table")
rename_ducklake_table("catalog.ducklake", "users", "customers")
```

### Column Operations

```python
from ducklake_pyspark import (
    alter_ducklake_add_column,
    alter_ducklake_drop_column,
    alter_ducklake_rename_column,
    alter_ducklake_set_type,
)
from pyspark.sql.types import StringType

# Add column (accepts PySpark DataType or DuckDB type string)
alter_ducklake_add_column("catalog.ducklake", "users", "email", StringType())
alter_ducklake_add_column("catalog.ducklake", "users", "score", "DOUBLE")

# Drop column
alter_ducklake_drop_column("catalog.ducklake", "users", "email")

# Rename column
alter_ducklake_rename_column("catalog.ducklake", "users", "score", "rating")

# Change column type
alter_ducklake_set_type("catalog.ducklake", "users", "id", "BIGINT")
```

### Partitioning and Sort Keys

```python
from ducklake_pyspark import (
    alter_ducklake_set_partitioned_by,
    alter_ducklake_set_sort_keys,
    alter_ducklake_reset_sort_keys,
)

alter_ducklake_set_partitioned_by("catalog.ducklake", "events", ["region", "date"])
alter_ducklake_set_sort_keys("catalog.ducklake", "events", ["ts", ("value", "DESC")])
alter_ducklake_reset_sort_keys("catalog.ducklake", "events")
```

### Views

```python
from ducklake_pyspark import create_ducklake_view, drop_ducklake_view

create_ducklake_view("catalog.ducklake", "active_users", "SELECT * FROM users WHERE active = true")
drop_ducklake_view("catalog.ducklake", "active_users")
```

### Tags

```python
from ducklake_pyspark import (
    set_ducklake_table_tag,
    set_ducklake_column_tag,
    delete_ducklake_table_tag,
    delete_ducklake_column_tag,
)

set_ducklake_table_tag("catalog.ducklake", "users", "owner", "data-team")
set_ducklake_column_tag("catalog.ducklake", "users", "email", "pii", "true")
delete_ducklake_table_tag("catalog.ducklake", "users", "owner")
delete_ducklake_column_tag("catalog.ducklake", "users", "email", "pii")
```

## Maintenance

```python
from ducklake_pyspark import expire_snapshots, vacuum_ducklake, rewrite_data_files_ducklake

# Compact data files (merge small files, apply deletes)
new_snap = rewrite_data_files_ducklake("catalog.ducklake", "users")

# Expire old snapshots (keep last 10)
expired = expire_snapshots("catalog.ducklake", keep_last_n=10)

# Delete orphaned Parquet files
deleted = vacuum_ducklake("catalog.ducklake")
```

## Catalog Inspection

```python
from ducklake_pyspark import (
    list_schemas,
    list_tables,
    list_views,
    list_snapshots,
    snapshot_changes,
    catalog_info,
    get_view,
    table_info,
)

# List schemas, tables, views
schemas = list_schemas("catalog.ducklake")
tables = list_tables("catalog.ducklake", schema="main")
views = list_views("catalog.ducklake")

# Snapshot history
snapshots = list_snapshots("catalog.ducklake", limit=20)
changes = snapshot_changes("catalog.ducklake", snapshot_id=5)

# Catalog summary
info = catalog_info("catalog.ducklake")

# View definition
view_def = get_view("catalog.ducklake", "active_users")

# Column info for a table
cols = table_info("catalog.ducklake", "users")
```

## Concurrency Control

PySpark write operations support OCC retry parameters:

```python
from ducklake_pyspark import write_ducklake, TransactionConflictError

# Automatic retry on conflict
write_ducklake(df, "catalog.ducklake", "users", mode="append",
    max_retries=5, retry_wait_ms=200, retry_backoff=2.0)

# Manual handling
try:
    write_ducklake(df, "catalog.ducklake", "users", mode="append", max_retries=0)
except TransactionConflictError as e:
    print(f"Conflict: {e}")
```

## Key Differences from Polars/Pandas

| Feature | Polars | Pandas | PySpark |
|---------|--------|--------|---------|
| Lazy scan | `scan_ducklake()` → LazyFrame | — (eager only) | Spark DataFrames are inherently lazy |
| Eager read | `read_ducklake()` → DataFrame | `read_ducklake()` → pd.DataFrame | `read_ducklake(spark, ...)` → DataFrame |
| CDC | `read_ducklake_changes()` (`start_version` / `end_version`) | `read_ducklake_changes()` (`start_version` / `end_version`) | `read_ducklake_changes(spark, ...)` (`start_snapshot` / `end_snapshot`) |
| Delete / update predicate | `pl.Expr` | callable / `True` / `False` | SQL string (`predicate_sql=`) |
| Table schema | `pl.Schema` / `dict[str, pl.DataType]` | `dict[str, str]` (DuckDB type strings) | `StructType` |
| Add column type | `pl.DataType` | DuckDB type string | PySpark DataType or DuckDB type string |
| Add files | ✅ `add_files_ducklake()` | ✅ `add_files_ducklake()` | ✅ `add_files_ducklake()` |
| Compaction | ✅ `rewrite_data_files_ducklake`, `merge_adjacent_files_ducklake`, `cleanup_old_files_ducklake`, `delete_orphaned_files_ducklake` | ✅ same as Polars | ⚠️ only `rewrite_data_files_ducklake` |
| Streaming | ✅ `DuckLakeStreamWriter` | ✅ `DuckLakeStreamWriter` | ❌ |
| `DuckLakeCatalog` class | ✅ | ✅ | ❌ — use top-level helpers (`list_schemas`, `list_tables`, `list_views`, `list_snapshots`, `snapshot_changes`, `catalog_info`, `get_view`, `table_info`) |
| Macros / `set_ducklake_option` | ✅ | ✅ | ❌ |

## Function index

For the complete list of `ducklake_pyspark` symbols and their per-parameter signatures, see:

- [`docs/api.md` → `ducklake_pyspark`](https://github.com/pdet/ducklake-dataframe/blob/main/docs/api.md#ducklake_pyspark) — full reference
- [[Compatibility]] / [`docs/compatibility.md`](https://github.com/pdet/ducklake-dataframe/blob/main/docs/compatibility.md) — what's available in PySpark vs Polars/Pandas vs DuckDB-DuckLake
- [[API Reference]] — quick cross-wrapper function index
