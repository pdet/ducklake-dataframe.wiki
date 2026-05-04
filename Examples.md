# Examples

> 📖 Tutorial-style examples also live in [`docs/index.md`](https://github.com/pdet/ducklake-dataframe/blob/main/docs/index.md) and [`docs/time-travel.md`](https://github.com/pdet/ducklake-dataframe/blob/main/docs/time-travel.md). For full per-function signatures see [`docs/api.md`](https://github.com/pdet/ducklake-dataframe/blob/main/docs/api.md).

Examples below use Polars; the Pandas and PySpark wrappers expose the same surface (with the per-engine differences listed in [`docs/api.md`](https://github.com/pdet/ducklake-dataframe/blob/main/docs/api.md) and [[Compatibility]]). The catalog file is bootstrapped automatically on the first write — no DuckDB initialization step needed. To bootstrap with DuckDB instead, see [[DuckDB Interop]].

---

## Reading Data

### Lazy Scan (recommended)

```python
import polars as pl
from ducklake_polars import scan_ducklake

# Full table scan
lf = scan_ducklake("catalog.ducklake", "users")

# With predicate and projection pushdown
result = (
    scan_ducklake("catalog.ducklake", "events")
    .filter(pl.col("region") == "us", pl.col("amount") > 100)
    .select("user_id", "amount", "ts")
    .sort("ts")
    .collect()
)
```

### Eager Read

```python
from ducklake_polars import read_ducklake

df = read_ducklake("catalog.ducklake", "users")

# Select specific columns
df = read_ducklake("catalog.ducklake", "users", columns=["id", "name"])
```

### Time Travel

```python
# By snapshot version
df_v3 = read_ducklake("catalog.ducklake", "users", snapshot_version=3)

# By timestamp
df_old = read_ducklake("catalog.ducklake", "users", snapshot_time="2025-06-15T10:00:00")

# Compare two snapshots
old = read_ducklake("catalog.ducklake", "users", snapshot_version=1)
new = read_ducklake("catalog.ducklake", "users")
diff = new.join(old, on="id", how="anti")  # new rows
```

### Non-default Schema

```python
df = read_ducklake("catalog.ducklake", "events", schema="analytics")
```

---

## Writing Data

### Create and Populate (error mode)

```python
from ducklake_polars import write_ducklake

df = pl.DataFrame({
    "id": [1, 2, 3],
    "name": ["Alice", "Bob", "Carol"],
    "score": [95.5, 87.3, 92.1],
})

# Creates the table; fails if it already exists
write_ducklake(df, "catalog.ducklake", "students", mode="error")
```

### Append

```python
new_rows = pl.DataFrame({
    "id": [4, 5],
    "name": ["Dave", "Eve"],
    "score": [88.0, 91.5],
})

# Creates table if missing, appends if exists
write_ducklake(new_rows, "catalog.ducklake", "students", mode="append")
```

### Overwrite

```python
replacement = pl.DataFrame({
    "id": [1, 2],
    "name": ["Alice Updated", "Bob Updated"],
    "score": [99.0, 99.0],
})

# Replaces all data (deletes old rows, inserts new)
write_ducklake(replacement, "catalog.ducklake", "students", mode="overwrite")
```

### With Commit Metadata

```python
write_ducklake(
    df, "catalog.ducklake", "users",
    mode="append",
    author="etl-pipeline",
    commit_message="Nightly user sync from CRM"
)
```

---

## Data Inlining

```python
# Small inserts stored in catalog instead of Parquet files
small_batch = pl.DataFrame({"id": [100], "name": ["Zara"], "score": [95.0]})
write_ducklake(
    small_batch, "catalog.ducklake", "students",
    mode="append",
    data_inlining_row_limit=20  # inline if ≤ 20 rows
)

# Larger insert triggers flush of inlined data + new data to Parquet
big_batch = pl.DataFrame({
    "id": list(range(101, 150)),
    "name": [f"Student_{i}" for i in range(101, 150)],
    "score": [80.0 + i % 20 for i in range(49)],
})
write_ducklake(
    big_batch, "catalog.ducklake", "students",
    mode="append",
    data_inlining_row_limit=20  # 49 rows > 20, writes Parquet + flushes inlined
)
```

---

## Deletes

```python
from ducklake_polars import delete_ducklake

# Delete rows matching a predicate
deleted_count = delete_ducklake(
    "catalog.ducklake", "students",
    pl.col("score") < 60.0
)
print(f"Deleted {deleted_count} rows")

# Delete with compound predicates
deleted = delete_ducklake(
    "catalog.ducklake", "events",
    (pl.col("region") == "test") & (pl.col("ts") < "2025-01-01")
)
```

---

## Updates

```python
from ducklake_polars import update_ducklake

# Update with literal values
updated = update_ducklake(
    "catalog.ducklake", "students",
    updates={"score": 100.0},
    predicate=pl.col("name") == "Alice"
)

# Update with expressions
updated = update_ducklake(
    "catalog.ducklake", "events",
    updates={"amount": pl.col("amount") * 1.1},
    predicate=pl.col("region") == "us"
)
```

---

## Merge (Upsert)

```python
from ducklake_polars import merge_ducklake

source = pl.DataFrame({
    "id": [1, 2, 999],
    "name": ["Alice v2", "Bob v2", "NewPerson"],
    "score": [100.0, 95.0, 88.0],
})

# Update matched, insert unmatched
rows_updated, rows_inserted = merge_ducklake(
    "catalog.ducklake", "students",
    source, on="id",
    when_matched_update=True,
    when_not_matched_insert=True,
)
print(f"Updated: {rows_updated}, Inserted: {rows_inserted}")

# Update only specific columns on match
rows_updated, rows_inserted = merge_ducklake(
    "catalog.ducklake", "students",
    source, on="id",
    when_matched_update={"score": pl.col("score")},  # only update score
    when_not_matched_insert=True,
)

# Composite key
merge_ducklake(
    "catalog.ducklake", "events",
    source_events, on=["user_id", "event_date"],
    when_matched_update=True,
)
```

---

## CREATE TABLE AS

```python
from ducklake_polars import create_table_as_ducklake

# Create table with data in a single snapshot
summary = pl.DataFrame({
    "region": ["us", "eu", "apac"],
    "total_sales": [1_000_000, 750_000, 500_000],
})
create_table_as_ducklake(summary, "catalog.ducklake", "sales_summary")
```

---

## DDL: Table Management

```python
from ducklake_polars import (
    create_ducklake_table,
    drop_ducklake_table,
    rename_ducklake_table,
)

# Create empty table
create_ducklake_table("catalog.ducklake", "logs", {
    "ts": pl.Datetime("us"),
    "level": pl.String,
    "message": pl.String,
    "metadata": pl.Struct({"key": pl.String, "value": pl.String}),
})

# Rename
rename_ducklake_table("catalog.ducklake", "logs", "event_logs")

# Drop
drop_ducklake_table("catalog.ducklake", "event_logs")
```

---

## DDL: Column Management

```python
from ducklake_polars import (
    alter_ducklake_add_column,
    alter_ducklake_drop_column,
    alter_ducklake_rename_column,
)

# Add column (existing rows get NULL)
alter_ducklake_add_column("catalog.ducklake", "users", "email", pl.String)

# Add column with default
alter_ducklake_add_column("catalog.ducklake", "users", "active", pl.Boolean, default=True)

# Rename column
alter_ducklake_rename_column("catalog.ducklake", "users", "email", "contact_email")

# Drop column
alter_ducklake_drop_column("catalog.ducklake", "users", "contact_email")
```

---

## DDL: Schema Management

```python
from ducklake_polars import create_ducklake_schema, drop_ducklake_schema

# Create schema
create_ducklake_schema("catalog.ducklake", "analytics")

# Create table in custom schema
create_ducklake_table("catalog.ducklake", "metrics", {
    "ts": pl.Datetime("us"),
    "value": pl.Float64,
}, schema="analytics")

# Drop schema (must be empty)
drop_ducklake_schema("catalog.ducklake", "analytics")

# Drop schema with all tables
drop_ducklake_schema("catalog.ducklake", "analytics", cascade=True)
```

---

## Partitioning

```python
from ducklake_polars import alter_ducklake_set_partitioned_by, write_ducklake

# Set partitioning on existing table
alter_ducklake_set_partitioned_by("catalog.ducklake", "events", ["region"])

# Subsequent inserts create partitioned Parquet files
events = pl.DataFrame({
    "region": ["us", "us", "eu", "eu", "apac"],
    "user_id": [1, 2, 3, 4, 5],
    "amount": [100.0, 200.0, 150.0, 300.0, 250.0],
})
write_ducklake(events, "catalog.ducklake", "events", mode="append")
# Creates: data/events/region=us/xxx.parquet, data/events/region=eu/xxx.parquet, etc.

# Reads automatically prune partitions
result = (
    scan_ducklake("catalog.ducklake", "events")
    .filter(pl.col("region") == "us")  # only reads us partition files
    .collect()
)
```

---

## Views

```python
from ducklake_polars import create_ducklake_view, drop_ducklake_view

# Create a view
create_ducklake_view(
    "catalog.ducklake", "active_users",
    "SELECT * FROM users WHERE active = true"
)

# Replace existing view
create_ducklake_view(
    "catalog.ducklake", "active_users",
    "SELECT id, name FROM users WHERE active = true AND score > 80",
    or_replace=True
)

# Drop view
drop_ducklake_view("catalog.ducklake", "active_users")
```

> **Note:** Views are metadata-only in DuckLake. ducklake-dataframe creates/drops view definitions; querying views requires DuckDB (or any engine that can resolve view SQL against the underlying tables).

---

## Change Data Feed

```python
from ducklake_polars import DuckLakeCatalog

catalog = DuckLakeCatalog("catalog.ducklake")

# Rows inserted between snapshot 1 and 5
insertions = catalog.table_insertions("users", start_version=1, end_version=5)

# Rows deleted between snapshot 1 and 5
deletions = catalog.table_deletions("users", start_version=1, end_version=5)

# Combined changes with change_type column
changes = catalog.table_changes("users", start_version=1, end_version=5)
print(changes.filter(pl.col("change_type") == "insert"))
print(changes.filter(pl.col("change_type") == "delete"))
```

---

## Catalog Inspection

```python
from ducklake_polars import DuckLakeCatalog

catalog = DuckLakeCatalog("catalog.ducklake")

# Snapshot history
print(catalog.snapshots())

# Current snapshot
print(catalog.current_snapshot())

# Schemas and tables
print(catalog.list_schemas())
print(catalog.list_tables())
print(catalog.list_tables(schema="analytics"))

# Table storage info
print(catalog.table_info())                    # all tables
print(catalog.table_info(table="users"))       # specific table

# File listing
print(catalog.list_files("users"))

# Catalog settings
print(catalog.options())
print(catalog.settings())
```

---

## Maintenance

```python
from ducklake_polars import expire_snapshots, vacuum_ducklake

# Step 1: Expire old snapshots (metadata cleanup)
expired = expire_snapshots("catalog.ducklake", keep_last_n=5)
print(f"Expired {expired} snapshots")

# Step 2: Delete orphaned Parquet files (disk cleanup)
deleted = vacuum_ducklake("catalog.ducklake")
print(f"Deleted {deleted} orphaned files")
```

---

## PostgreSQL Backend

```python
PG = "postgresql://user:pass@localhost:5432/mydb"

# All functions work the same way
df = read_ducklake(PG, "users")
write_ducklake(df, PG, "users", mode="append")
delete_ducklake(PG, "users", pl.col("id") == 1)

catalog = DuckLakeCatalog(PG)
print(catalog.snapshots())
```

---

## Full Pipeline Example

```python
import polars as pl
from ducklake_polars import (
    write_ducklake,
    read_ducklake,
    scan_ducklake,
    alter_ducklake_set_partitioned_by,
    merge_ducklake,
    expire_snapshots,
    vacuum_ducklake,
    DuckLakeCatalog,
)

CATALOG = "catalog.ducklake"

# 1. Initial load
orders = pl.DataFrame({
    "order_id": [1, 2, 3, 4, 5],
    "customer": ["Alice", "Bob", "Carol", "Alice", "Dave"],
    "amount": [100.0, 250.0, 75.0, 300.0, 150.0],
    "region": ["us", "eu", "us", "us", "apac"],
})
write_ducklake(orders, CATALOG, "orders", mode="error")

# 2. Set up partitioning
alter_ducklake_set_partitioned_by(CATALOG, "orders", ["region"])

# 3. Daily incremental merge
daily_orders = pl.DataFrame({
    "order_id": [3, 6],
    "customer": ["Carol", "Eve"],
    "amount": [80.0, 200.0],  # order 3 updated, order 6 is new
    "region": ["us", "eu"],
})
updated, inserted = merge_ducklake(
    CATALOG, "orders", daily_orders, on="order_id",
    when_matched_update=True,
    when_not_matched_insert=True,
)

# 4. Query with partition pruning
us_total = (
    scan_ducklake(CATALOG, "orders")
    .filter(pl.col("region") == "us")
    .select(pl.col("amount").sum().alias("total"))
    .collect()
)

# 5. Inspect changes
catalog = DuckLakeCatalog(CATALOG)
changes = catalog.table_changes("orders", start_version=1, end_version=catalog.current_snapshot().item())

# 6. Maintenance
expire_snapshots(CATALOG, keep_last_n=10)
vacuum_ducklake(CATALOG)
```
