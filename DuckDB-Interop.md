# DuckDB Interoperability

> 📖 **Canonical references:** the "DuckDB" / interop sections of [`docs/backends.md`](https://github.com/pdet/ducklake-dataframe/blob/main/docs/backends.md) and the per-feature gap matrix in [[Compatibility]] / [`docs/compatibility.md`](https://github.com/pdet/ducklake-dataframe/blob/main/docs/compatibility.md).

ducklake-dataframe (Polars / Pandas / PySpark) produces catalogs fully interoperable with DuckDB's native DuckLake extension. Both tools read and write the same metadata format.

## Catalog Initialization

Either tool can create the catalog — they share the same on-disk format.

**Bootstrap with ducklake-dataframe (no DuckDB needed):**

```python
from ducklake_polars import write_ducklake
import polars as pl
write_ducklake(pl.DataFrame({"id": [1]}), "catalog.ducklake", "users", mode="error")
```

**Bootstrap with DuckDB:**

```python
import duckdb
con = duckdb.connect()
con.execute("INSTALL ducklake; LOAD ducklake")
con.execute("ATTACH 'ducklake:sqlite:catalog.ducklake' AS lake (DATA_PATH 'data/')")
con.execute("CREATE TABLE lake.users (id INTEGER, name VARCHAR)")
con.close()
```

Either way, both tools can then read and write the same catalog. New catalogs default to format **v1.0**; legacy v0.3 / v0.4 catalogs are read-compatible and can be migrated in place via `migrate_catalog(path)`.

## Cross-Tool Patterns

### DuckDB Creates → ducklake-dataframe Reads

```python
import duckdb
import polars as pl
from ducklake_polars import read_ducklake

# DuckDB creates and populates
con = duckdb.connect()
con.execute("INSTALL ducklake; LOAD ducklake")
con.execute("ATTACH 'ducklake:sqlite:catalog.ducklake' AS lake (DATA_PATH 'data/')")
con.execute("CREATE TABLE lake.users (id INTEGER, name VARCHAR, score DOUBLE)")
con.execute("INSERT INTO lake.users VALUES (1, 'Alice', 95.5), (2, 'Bob', 87.3)")
con.close()

# ducklake-dataframe reads
df = read_ducklake("catalog.ducklake", "users")
# shape: (2, 3)
# ┌─────┬───────┬───────┐
# │ id  ┆ name  ┆ score │
# │ --- ┆ ---   ┆ ---   │
# │ i32 ┆ str   ┆ f64   │
# ╞═════╪═══════╪═══════╡
# │ 1   ┆ Alice ┆ 95.5  │
# │ 2   ┆ Bob   ┆ 87.3  │
# └─────┴───────┴───────┘
```

### ducklake-dataframe Writes → DuckDB Reads

```python
from ducklake_polars import write_ducklake

# ducklake-dataframe writes new data
df = pl.DataFrame({"id": [3, 4], "name": ["Carol", "Dave"], "score": [92.1, 88.0]})
write_ducklake(df, "catalog.ducklake", "users", mode="append")

# DuckDB reads it back
con = duckdb.connect()
con.execute("INSTALL ducklake; LOAD ducklake")
con.execute("ATTACH 'ducklake:sqlite:catalog.ducklake' AS lake (DATA_PATH 'data/')")
result = con.execute("SELECT * FROM lake.users ORDER BY id").fetchall()
# [(1, 'Alice', 95.5), (2, 'Bob', 87.3), (3, 'Carol', 92.1), (4, 'Dave', 88.0)]
con.close()
```

### Mixed Operations

You can freely alternate between DuckDB and ducklake-dataframe operations on the same catalog:

```python
# DuckDB: create table
con.execute("CREATE TABLE lake.events (ts TIMESTAMP, region VARCHAR, amount DOUBLE)")

# ducklake-dataframe: add column
alter_ducklake_add_column("catalog.ducklake", "events", "source", pl.String)

# DuckDB: insert data
con.execute("INSERT INTO lake.events VALUES ('2025-01-01', 'us', 100.0, 'web')")

# ducklake-dataframe: insert more data
write_ducklake(more_events, "catalog.ducklake", "events", mode="append")

# DuckDB: query everything
con.execute("SELECT * FROM lake.events")
```

**Important:** SQLite catalogs serialise writers via filesystem locking — close one tool's write transaction before the other commits to avoid `database is locked` errors. ducklake-dataframe's OCC retry layer handles transient contention automatically (`max_retries=`). PostgreSQL catalogs support concurrent writers via MVCC.

## Column Mapping: `map_by_name`

DuckLake supports multiple strategies for matching Parquet columns to catalog columns. ducklake-dataframe uses **`map_by_name`** exclusively.

### What is `map_by_name`?

Instead of using Parquet field IDs (which would require pyarrow to write), columns are matched **by their name** in the Parquet file. This is set in the `ducklake_column_mapping` table:

```sql
SELECT * FROM ducklake_column_mapping;
-- mapping_type: 'map_by_name'
```

### Why `map_by_name`?

- **No pyarrow dependency:** Polars' native `write_parquet()` doesn't support custom field_id metadata. With `map_by_name`, this doesn't matter.
- **Simpler implementation:** Column matching is just string comparison.
- **DuckDB compatible:** DuckDB's DuckLake extension reads `map_by_name` catalogs natively.

### Column Renames

When a column is renamed, old Parquet files still have the old name. DuckLake handles this via `ducklake_name_mapping`:

```sql
SELECT * FROM ducklake_name_mapping;
-- column_id | old_name | new_name | begin_snapshot
-- 3         | email    | contact_email | 5
```

When reading, ducklake-dataframe checks the name mapping and reads the old column name from old files, the new name from new files.

## Feature Interop Matrix

For the full per-wrapper compatibility matrix versus DuckDB-DuckLake, see [[Compatibility]] / [`docs/compatibility.md`](https://github.com/pdet/ducklake-dataframe/blob/main/docs/compatibility.md). The table below summarises read/write interop only.

| Feature | DuckDB Creates → Polars Reads | Polars Creates → DuckDB Reads |
|---------|:-----------------------------:|:-----------------------------:|
| Basic tables | ✅ | ✅ |
| INSERT data | ✅ | ✅ |
| DELETE (position deletes) | ✅ | ✅ |
| UPDATE | ✅ | ✅ |
| MERGE | ✅ | ✅ |
| ADD COLUMN | ✅ | ✅ |
| DROP COLUMN | ✅ | ✅ |
| RENAME COLUMN | ✅ | ✅ |
| Partitioned tables | ✅ | ✅ |
| Data inlining | ✅ | ✅ |
| Views (metadata) | ✅ | ✅ |
| Views (query execution) | N/A (Polars doesn't execute SQL views) | ✅ |
| Time travel | ✅ | ✅ |
| Schema evolution | ✅ | ✅ |
| CREATE/DROP SCHEMA | ✅ | ✅ |
| RENAME TABLE | ✅ | ✅ |
| Expire snapshots | ✅ | ✅ |
| Vacuum | ✅ | ✅ |
| Nested types (LIST, STRUCT) | ✅ | ✅ |
| MAP type | ⚠️ Polars reader limitation | ✅ |
| HUGEINT/UHUGEINT | ⚠️ Precision loss (Float64 in Parquet) | ⚠️ |

## DDL Interop

### Tables Created by ducklake-dataframe

DuckDB sees them immediately (after re-attaching or within the same session):

```python
# ducklake-dataframe creates
create_ducklake_table("catalog.ducklake", "metrics", {"ts": pl.Datetime("us"), "value": pl.Float64})

# DuckDB queries
con.execute("SELECT * FROM lake.metrics")  # works
con.execute("DESCRIBE lake.metrics")       # shows ts TIMESTAMP, value DOUBLE
```

### Schema Evolution Interop

```python
# ducklake-dataframe adds column
alter_ducklake_add_column("catalog.ducklake", "metrics", "source", pl.String)

# DuckDB sees the new column
con.execute("DESCRIBE lake.metrics")
# ts     TIMESTAMP
# value  DOUBLE
# source VARCHAR    (nullable)
```

### View Interop

```python
# ducklake-dataframe creates view
create_ducklake_view("catalog.ducklake", "recent_metrics", "SELECT * FROM metrics WHERE ts > '2025-01-01'")

# DuckDB can query it
con.execute("SELECT * FROM lake.recent_metrics")
```

### Partition Interop

```python
# ducklake-dataframe sets partitioning and writes
alter_ducklake_set_partitioned_by("catalog.ducklake", "events", ["region"])
write_ducklake(events_df, "catalog.ducklake", "events", mode="append")

# DuckDB reads with partition pruning
con.execute("SELECT * FROM lake.events WHERE region = 'us'")  # prunes non-us partitions
```

## Connection Management

### SQLite — single writer + concurrent readers

SQLite catalogs serialise writers via filesystem locking and the WAL mode that ducklake-dataframe enables on first write. ducklake-dataframe wraps every write in OCC retries; if you mix DuckDB into the same workflow, close one tool's write transaction before the other commits to avoid `database is locked` errors:

```python
# ✅ Sequential writes
con = duckdb.connect()
con.execute("ATTACH 'ducklake:sqlite:catalog.ducklake' AS lake")
con.execute("INSERT INTO lake.users VALUES (1, 'Alice')")
con.close()  # release the SQLite write lock

write_ducklake(df, "catalog.ducklake", "users", mode="append")  # safe
```

For concurrent multi-writer pipelines, use the PostgreSQL backend — it handles concurrent writes via MVCC and snapshot-isolated transactions.

### PostgreSQL Connections

For PostgreSQL backends, both tools connect via standard PostgreSQL clients. Ensure connection strings match:

```python
PG = "postgresql://user:pass@localhost:5432/mydb"

# DuckDB
con.execute(f"ATTACH 'ducklake:{PG}' AS lake (DATA_PATH 'data/')")

# ducklake-dataframe
df = read_ducklake(PG, "users")
```

### Data Path Consistency

Both tools must agree on where data files live. If the catalog stores `DATA_PATH 'data/'`, both DuckDB and ducklake-dataframe will look for Parquet files relative to that path. Use `data_path` override if needed:

```python
# If catalog was created with relative path but you're running from a different directory
df = read_ducklake("catalog.ducklake", "users", data_path="/absolute/path/to/data/")
```
