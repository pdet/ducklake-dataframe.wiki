# PySpark Integration

The `ducklake_pyspark` module provides a complete PySpark interface to DuckLake catalogs — read, write, DDL, CDC, maintenance, and catalog inspection. All 35 public functions are documented below.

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

# Update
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
| Lazy scan | `scan_ducklake()` → LazyFrame | — | — |
| Eager read | `read_ducklake()` → DataFrame | `read_ducklake()` → pd.DataFrame | `read_ducklake(spark, ...)` → DataFrame |
| CDC | `read_ducklake_changes()` | `read_ducklake_changes()` | `read_ducklake_changes(spark, ...)` |
| Delete predicate | `pl.Expr` | callable | SQL string |
| Table schema | `pl.Schema` | `dict[str, str]` | `StructType` |
| Add column type | `pl.DataType` | DuckDB string | PySpark DataType or DuckDB string |
| Add files | `add_files_ducklake()` | — | `add_files_ducklake()` |
| Compaction | `rewrite_data_files_ducklake()` | `rewrite_data_files_ducklake()` | `rewrite_data_files_ducklake()` |
| Streaming | `DuckLakeStreamWriter` | — | — |

## Complete Function List (35)

### Read (2)
1. `read_ducklake` — Read table into PySpark DataFrame
2. `read_ducklake_changes` — CDC between snapshots

### Write (5)
3. `write_ducklake` — Write DataFrame to table
4. `create_ducklake_table` — Create empty table with schema
5. `delete_ducklake` — Delete matching rows
6. `update_ducklake` — Update matching rows
7. `merge_ducklake` — Upsert (merge) into table

### Create (2)
8. `create_table_as_ducklake` — CTAS in single snapshot
9. `add_files_ducklake` — Register existing Parquet files

### DDL (13)
10. `alter_ducklake_add_column` — Add column
11. `alter_ducklake_drop_column` — Drop column
12. `alter_ducklake_rename_column` — Rename column
13. `alter_ducklake_set_type` — Change column type
14. `alter_ducklake_set_partitioned_by` — Set partitioning
15. `alter_ducklake_set_sort_keys` — Set sort keys
16. `alter_ducklake_reset_sort_keys` — Remove sort keys
17. `drop_ducklake_table` — Drop table
18. `create_ducklake_schema` — Create schema
19. `drop_ducklake_schema` — Drop schema
20. `rename_ducklake_table` — Rename table
21. `create_ducklake_view` — Create view
22. `drop_ducklake_view` — Drop view

### Tags (4)
23. `set_ducklake_table_tag` — Set table tag
24. `set_ducklake_column_tag` — Set column tag
25. `delete_ducklake_table_tag` — Remove table tag
26. `delete_ducklake_column_tag` — Remove column tag

### Maintenance (3)
27. `expire_snapshots` — Expire old snapshots
28. `vacuum_ducklake` — Delete orphaned files
29. `rewrite_data_files_ducklake` — Compact data files

### Catalog (7)
30. `list_schemas` — List all schemas
31. `list_tables` — List tables in schema
32. `list_views` — List views in schema
33. `list_snapshots` — List recent snapshots
34. `snapshot_changes` — Get changes for snapshot
35. `catalog_info` — Catalog summary

### Other
- `TransactionConflictError` — Exception for OCC conflicts
- `get_view` — Get view definition
- `table_info` — Get column info for table
