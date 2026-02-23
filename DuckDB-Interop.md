# DuckDB Interoperability

ducklake-polars produces catalogs fully interoperable with DuckDB's DuckLake extension. Both tools read and write the same metadata format.

## Catalog Initialization

**DuckDB must initialize the catalog first.** ducklake-polars cannot create the metadata schema (the `ducklake_*` tables). This is a one-time setup:

```python
import duckdb

con = duckdb.connect()
con.execute("INSTALL ducklake; LOAD ducklake")

# SQLite backend
con.execute("ATTACH 'ducklake:sqlite:catalog.ducklake' AS lake (DATA_PATH 'data/')")

# PostgreSQL backend
con.execute("ATTACH 'ducklake:postgresql://user:pass@localhost/mydb' AS lake (DATA_PATH 'data/')")

# Create initial tables if desired
con.execute("CREATE TABLE lake.users (id INTEGER, name VARCHAR)")
con.close()
```

After this, ducklake-polars can read and write freely.

## Cross-Tool Patterns

### DuckDB Creates → ducklake-polars Reads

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

# ducklake-polars reads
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

### ducklake-polars Writes → DuckDB Reads

```python
from ducklake_polars import write_ducklake

# ducklake-polars writes new data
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

You can freely alternate between DuckDB and ducklake-polars operations on the same catalog:

```python
# DuckDB: create table
con.execute("CREATE TABLE lake.events (ts TIMESTAMP, region VARCHAR, amount DOUBLE)")

# ducklake-polars: add column
alter_ducklake_add_column("catalog.ducklake", "events", "source", pl.String)

# DuckDB: insert data
con.execute("INSERT INTO lake.events VALUES ('2025-01-01', 'us', 100.0, 'web')")

# ducklake-polars: insert more data
write_ducklake(more_events, "catalog.ducklake", "events", mode="append")

# DuckDB: query everything
con.execute("SELECT * FROM lake.events")
```

**Important:** Close DuckDB connections before ducklake-polars writes (and vice versa). Both tools assume single-writer access.

## Column Mapping: `map_by_name`

DuckLake supports multiple strategies for matching Parquet columns to catalog columns. ducklake-polars uses **`map_by_name`** exclusively.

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

When reading, ducklake-polars checks the name mapping and reads the old column name from old files, the new name from new files.

## Feature Interop Matrix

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

### Tables Created by ducklake-polars

DuckDB sees them immediately (after re-attaching or within the same session):

```python
# ducklake-polars creates
create_ducklake_table("catalog.ducklake", "metrics", {"ts": pl.Datetime("us"), "value": pl.Float64})

# DuckDB queries
con.execute("SELECT * FROM lake.metrics")  # works
con.execute("DESCRIBE lake.metrics")       # shows ts TIMESTAMP, value DOUBLE
```

### Schema Evolution Interop

```python
# ducklake-polars adds column
alter_ducklake_add_column("catalog.ducklake", "metrics", "source", pl.String)

# DuckDB sees the new column
con.execute("DESCRIBE lake.metrics")
# ts     TIMESTAMP
# value  DOUBLE
# source VARCHAR    (nullable)
```

### View Interop

```python
# ducklake-polars creates view
create_ducklake_view("catalog.ducklake", "recent_metrics", "SELECT * FROM metrics WHERE ts > '2025-01-01'")

# DuckDB can query it
con.execute("SELECT * FROM lake.recent_metrics")
```

### Partition Interop

```python
# ducklake-polars sets partitioning and writes
alter_ducklake_set_partitioned_by("catalog.ducklake", "events", ["region"])
write_ducklake(events_df, "catalog.ducklake", "events", mode="append")

# DuckDB reads with partition pruning
con.execute("SELECT * FROM lake.events WHERE region = 'us'")  # prunes non-us partitions
```

## Connection Management

### Single Writer Rule

Both DuckDB and ducklake-polars assume single-writer access. Don't have both writing simultaneously:

```python
# ❌ Bad: concurrent writes
con = duckdb.connect()
con.execute("ATTACH 'ducklake:sqlite:catalog.ducklake' AS lake")
con.execute("INSERT INTO lake.users VALUES (1, 'Alice')")  # DuckDB has a write lock
write_ducklake(df, "catalog.ducklake", "users", mode="append")  # may fail or corrupt

# ✅ Good: sequential writes
con = duckdb.connect()
con.execute("ATTACH 'ducklake:sqlite:catalog.ducklake' AS lake")
con.execute("INSERT INTO lake.users VALUES (1, 'Alice')")
con.close()  # release connection

write_ducklake(df, "catalog.ducklake", "users", mode="append")  # safe
```

### PostgreSQL Connections

For PostgreSQL backends, both tools connect via standard PostgreSQL clients. Ensure connection strings match:

```python
PG = "postgresql://user:pass@localhost:5432/mydb"

# DuckDB
con.execute(f"ATTACH 'ducklake:{PG}' AS lake (DATA_PATH 'data/')")

# ducklake-polars
df = read_ducklake(PG, "users")
```

### Data Path Consistency

Both tools must agree on where data files live. If the catalog stores `DATA_PATH 'data/'`, both DuckDB and ducklake-polars will look for Parquet files relative to that path. Use `data_path` override if needed:

```python
# If catalog was created with relative path but you're running from a different directory
df = read_ducklake("catalog.ducklake", "users", data_path="/absolute/path/to/data/")
```
