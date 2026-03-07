# API Reference

All functions are importable from `ducklake_polars`:

```python
from ducklake_polars import scan_ducklake, write_ducklake, DuckLakeCatalog  # etc.
```

---

## Reading

### `scan_ducklake`

```python
scan_ducklake(
    path: str | Path,
    table: str,
    *,
    schema: str = "main",
    snapshot_version: int | None = None,
    snapshot_time: datetime | str | None = None,
    data_path: str | Path | None = None,
) -> pl.LazyFrame
```

Lazily read a DuckLake table as a Polars LazyFrame. Supports predicate pushdown, projection pushdown, and file pruning.

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `path` | `str \| Path` | required | Catalog path (`.ducklake`/`.db`) or PostgreSQL connection string |
| `table` | `str` | required | Table name |
| `schema` | `str` | `"main"` | Schema name |
| `snapshot_version` | `int \| None` | `None` | Read at specific snapshot version |
| `snapshot_time` | `datetime \| str \| None` | `None` | Read at specific timestamp (ISO format string or datetime) |
| `data_path` | `str \| Path \| None` | `None` | Override the catalog's data path |

**Returns:** `pl.LazyFrame`

**Raises:** `ValueError` if both `snapshot_version` and `snapshot_time` are specified, or table/snapshot not found.

---

### `read_ducklake`

```python
read_ducklake(
    path: str | Path,
    table: str,
    *,
    schema: str = "main",
    columns: list[str] | None = None,
    snapshot_version: int | None = None,
    snapshot_time: datetime | str | None = None,
    data_path: str | Path | None = None,
) -> pl.DataFrame
```

Eager read — convenience wrapper around `scan_ducklake(...).collect()`.

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `columns` | `list[str] \| None` | `None` | Columns to select (None = all) |
| *(other params same as `scan_ducklake`)* | | | |

**Returns:** `pl.DataFrame`

---

### `read_ducklake_changes`

```python
read_ducklake_changes(
    path: str | Path,
    table: str,
    *,
    schema: str = "main",
    start_snapshot: int | None = None,
    end_snapshot: int | None = None,
    data_path: str | Path | None = None,
) -> pl.DataFrame
```

Read change data capture (CDC) between two snapshots. Returns a DataFrame with all table columns plus `snapshot_id` and `change_type` (`"insert"` or `"delete"`).

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `start_snapshot` | `int \| None` | `None` | Start of range (exclusive). `None` = from beginning. |
| `end_snapshot` | `int \| None` | `None` | End of range (inclusive). `None` = to latest. |

**Returns:** `pl.DataFrame`

---

## Writing

### `write_ducklake`

```python
write_ducklake(
    df: pl.DataFrame,
    path: str | Path,
    table: str,
    *,
    schema: str = "main",
    mode: str = "error",
    data_path: str | Path | None = None,
    data_inlining_row_limit: int = 0,
    author: str | None = None,
    commit_message: str | None = None,
    max_retries: int = 3,
    retry_wait_ms: float = 100,
    retry_backoff: float = 2.0,
    schema_evolution: str = "strict",
) -> None
```

Write a DataFrame to a DuckLake table.

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `df` | `pl.DataFrame` | required | Data to write |
| `path` | `str \| Path` | required | Catalog path or PostgreSQL connection string |
| `table` | `str` | required | Table name |
| `schema` | `str` | `"main"` | Schema name |
| `mode` | `str` | `"error"` | `"error"` (fail if exists), `"append"`, or `"overwrite"` |
| `data_path` | `str \| Path \| None` | `None` | Override data path |
| `data_inlining_row_limit` | `int` | `0` | Max rows to inline in catalog (0 = disabled) |
| `author` | `str \| None` | `None` | Author recorded in snapshot |
| `commit_message` | `str \| None` | `None` | Commit message recorded in snapshot |
| `max_retries` | `int` | `3` | Max OCC retries on `TransactionConflictError` |
| `retry_wait_ms` | `float` | `100` | Initial wait between retries (ms) |
| `retry_backoff` | `float` | `2.0` | Exponential backoff multiplier |
| `schema_evolution` | `str` | `"strict"` | `"strict"` or `"merge"` (auto-add new columns) |

---

### `delete_ducklake`

```python
delete_ducklake(
    path: str | Path,
    table: str,
    predicate: pl.Expr,
    *,
    schema: str = "main",
    data_path: str | Path | None = None,
    data_inlining_row_limit: int = 0,
    author: str | None = None,
    commit_message: str | None = None,
) -> int
```

Delete rows matching a predicate. Creates Iceberg-compatible position-delete files. For inlined data, sets `end_snapshot` on matching rows. If no rows match, no snapshot is created.

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `predicate` | `pl.Expr` | required | Boolean expression — rows where `True` are deleted |

**Returns:** `int` — number of rows deleted.

---

### `update_ducklake`

```python
update_ducklake(
    path: str | Path,
    table: str,
    updates: dict[str, object],
    predicate: pl.Expr,
    *,
    schema: str = "main",
    data_path: str | Path | None = None,
    data_inlining_row_limit: int = 0,
    author: str | None = None,
    commit_message: str | None = None,
) -> int
```

Atomically delete old rows and insert updated rows in a single snapshot.

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `updates` | `dict[str, object]` | required | Column → new value mapping. Values can be literals or `pl.Expr` |
| `predicate` | `pl.Expr` | required | Rows where `True` are updated |

**Returns:** `int` — number of rows updated.

---

### `merge_ducklake`

```python
merge_ducklake(
    path: str | Path,
    table: str,
    source_df: pl.DataFrame,
    on: str | list[str],
    *,
    when_matched_update: dict[str, object] | bool | None = None,
    when_not_matched_insert: bool = True,
    schema: str = "main",
    data_path: str | Path | None = None,
    data_inlining_row_limit: int = 0,
    author: str | None = None,
    commit_message: str | None = None,
    max_retries: int = 3,
    retry_wait_ms: float = 100,
) -> tuple[int, int]
```

Merge (upsert) a source DataFrame into a target table. Implemented as delete + insert in a single snapshot.

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `source_df` | `pl.DataFrame` | required | Source data |
| `on` | `str \| list[str]` | required | Join key column(s) |
| `when_matched_update` | `dict \| bool \| None` | `None` | `None` = no update, `True` = replace with source, `dict` = specific column updates |
| `when_not_matched_insert` | `bool` | `True` | Insert unmatched source rows |
| `max_retries` | `int` | `3` | Max OCC retries |
| `retry_wait_ms` | `float` | `100` | Initial wait between retries (ms) |

**Returns:** `tuple[int, int]` — `(rows_updated, rows_inserted)`.

---

### `create_table_as_ducklake`

```python
create_table_as_ducklake(
    df: pl.DataFrame,
    path: str | Path,
    table: str,
    *,
    schema: str = "main",
    data_path: str | Path | None = None,
    data_inlining_row_limit: int = 0,
    author: str | None = None,
    commit_message: str | None = None,
) -> None
```

Create a new table and insert data in a single snapshot (equivalent to `CREATE TABLE AS SELECT`). Schema is inferred from the DataFrame.

**Raises:** `ValueError` if table already exists.

---

### `add_files_ducklake`

```python
add_files_ducklake(
    path: str | Path,
    table: str,
    file_paths: list[str],
    *,
    schema: str = "main",
    data_path: str | Path | None = None,
    author: str | None = None,
    commit_message: str | None = None,
    max_retries: int = 3,
    retry_wait_ms: float = 100,
    retry_backoff: float = 2.0,
) -> int
```

Register existing Parquet files into a DuckLake table without copying. Schema validation is performed against the table's column definitions.

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `file_paths` | `list[str]` | required | Paths to Parquet files to register |

**Returns:** `int` — the new snapshot ID.

**Raises:** `ValueError` if the table does not exist or schemas do not match.

---

## DDL

### `create_ducklake_table`

```python
create_ducklake_table(
    path: str | Path,
    table: str,
    polars_schema: pl.Schema | dict[str, pl.DataType],
    *,
    schema: str = "main",
    data_path: str | Path | None = None,
    author: str | None = None,
    commit_message: str | None = None,
) -> None
```

Create an empty table with the given schema.

---

### `alter_ducklake_add_column`

```python
alter_ducklake_add_column(
    path: str | Path,
    table: str,
    col_name: str,
    dtype: pl.DataType,
    *,
    default: object = None,
    schema: str = "main",
    data_path: str | Path | None = None,
    author: str | None = None,
    commit_message: str | None = None,
) -> None
```

Add a column. Existing rows get `NULL` (or `default` if specified).

---

### `alter_ducklake_drop_column`

```python
alter_ducklake_drop_column(
    path: str | Path,
    table: str,
    col_name: str,
    *,
    schema: str = "main",
    data_path: str | Path | None = None,
    author: str | None = None,
    commit_message: str | None = None,
) -> None
```

Drop a column from a table. Sets `end_snapshot` on the column history.

---

### `alter_ducklake_rename_column`

```python
alter_ducklake_rename_column(
    path: str | Path,
    table: str,
    old_col_name: str,
    new_col_name: str,
    *,
    schema: str = "main",
    data_path: str | Path | None = None,
    author: str | None = None,
    commit_message: str | None = None,
) -> None
```

Rename a column. Creates a `ducklake_name_mapping` entry so old Parquet files are read correctly.

---

### `alter_ducklake_set_type`

```python
alter_ducklake_set_type(
    path: str | Path,
    table: str,
    col_name: str,
    new_type: str,
    *,
    schema: str = "main",
    data_path: str | Path | None = None,
    author: str | None = None,
    commit_message: str | None = None,
) -> None
```

Change column type (DuckDB type string).

---

### `alter_ducklake_set_partitioned_by`

```python
alter_ducklake_set_partitioned_by(
    path: str | Path,
    table: str,
    columns: list[str],
    *,
    schema: str = "main",
    data_path: str | Path | None = None,
    author: str | None = None,
    commit_message: str | None = None,
) -> None
```

Set identity-transform partitioning. Future inserts write one Parquet file per unique partition value combination using Hive-style directory layout.

---

### `alter_ducklake_set_sort_keys`

```python
alter_ducklake_set_sort_keys(
    path: str | Path,
    table: str,
    sort_keys: list[str | tuple],
    *,
    schema: str = "main",
    data_path: str | Path | None = None,
    author: str | None = None,
    commit_message: str | None = None,
) -> None
```

Set sort keys for a table. Keys can be `"col"`, `("col", "DESC")`, or `("col", "ASC", "NULLS_FIRST")`.

---

### `alter_ducklake_reset_sort_keys`

```python
alter_ducklake_reset_sort_keys(
    path: str | Path,
    table: str,
    *,
    schema: str = "main",
    data_path: str | Path | None = None,
    author: str | None = None,
    commit_message: str | None = None,
) -> None
```

Remove sort keys from a table.

---

### `drop_ducklake_table`

```python
drop_ducklake_table(
    path: str | Path,
    table: str,
    *,
    schema: str = "main",
    data_path: str | Path | None = None,
    author: str | None = None,
    commit_message: str | None = None,
) -> None
```

---

### `rename_ducklake_table`

```python
rename_ducklake_table(
    path: str | Path,
    old_table: str,
    new_table: str,
    *,
    schema: str = "main",
    data_path: str | Path | None = None,
    author: str | None = None,
    commit_message: str | None = None,
) -> None
```

---

### `create_ducklake_schema`

```python
create_ducklake_schema(
    path: str | Path,
    schema_name: str,
    *,
    data_path: str | Path | None = None,
    author: str | None = None,
    commit_message: str | None = None,
) -> None
```

---

### `drop_ducklake_schema`

```python
drop_ducklake_schema(
    path: str | Path,
    schema_name: str,
    *,
    cascade: bool = False,
    data_path: str | Path | None = None,
    author: str | None = None,
    commit_message: str | None = None,
) -> None
```

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `cascade` | `bool` | `False` | If `True`, drop all tables first. If `False`, raise if schema has tables. |

---

### `create_ducklake_view`

```python
create_ducklake_view(
    path: str | Path,
    view_name: str,
    sql: str,
    *,
    schema: str = "main",
    or_replace: bool = False,
    data_path: str | Path | None = None,
    author: str | None = None,
    commit_message: str | None = None,
) -> None
```

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `sql` | `str` | required | SQL definition of the view |
| `or_replace` | `bool` | `False` | Replace existing view with same name |

---

### `drop_ducklake_view`

```python
drop_ducklake_view(
    path: str | Path,
    view_name: str,
    *,
    schema: str = "main",
    data_path: str | Path | None = None,
    author: str | None = None,
    commit_message: str | None = None,
) -> None
```

---

### Tags

```python
set_ducklake_table_tag(path, table, key, value, *, schema="main", ...)
set_ducklake_column_tag(path, table, col, key, value, *, schema="main", ...)
delete_ducklake_table_tag(path, table, key, *, schema="main", ...)
delete_ducklake_column_tag(path, table, col, key, *, schema="main", ...)
```

Set or remove key-value metadata tags on tables and columns. Interoperable with DuckDB's `COMMENT ON`.

---

## Maintenance

### `expire_snapshots`

```python
expire_snapshots(
    path: str | Path,
    *,
    older_than_snapshot: int | None = None,
    keep_last_n: int | None = None,
    data_path: str | Path | None = None,
) -> int
```

Expire old snapshots and clean up associated metadata (snapshot_changes, data files, delete files, stats, partition values whose `end_snapshot` falls in the expired range).

Metadata-only — call `vacuum_ducklake` afterwards to delete orphaned Parquet files.

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `older_than_snapshot` | `int \| None` | `None` | Expire snapshots with `id < value` |
| `keep_last_n` | `int \| None` | `None` | Keep N most recent, expire rest |

Cannot combine both parameters.

**Returns:** `int` — number of snapshots expired.

---

### `vacuum_ducklake`

```python
vacuum_ducklake(
    path: str | Path,
    *,
    data_path: str | Path | None = None,
) -> int
```

Delete orphaned `.parquet` files not referenced by any `ducklake_data_file` or `ducklake_delete_file` entry. Run `expire_snapshots` first.

**Returns:** `int` — number of files deleted.

---

### `rewrite_data_files_ducklake`

```python
rewrite_data_files_ducklake(
    path: str | Path,
    table: str,
    *,
    schema: str = "main",
    data_path: str | Path | None = None,
    author: str | None = None,
    commit_message: str | None = None,
    max_retries: int = 3,
    retry_wait_ms: float = 100,
    retry_backoff: float = 2.0,
) -> int
```

Compact data files — reads all data files for a table, applies any pending position-delete files, and writes a single new Parquet file. Returns the new snapshot ID, or -1 if no compaction was needed.

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `max_retries` | `int` | `3` | Max OCC retries on conflict |
| `retry_wait_ms` | `float` | `100` | Initial wait between retries (ms) |
| `retry_backoff` | `float` | `2.0` | Exponential backoff multiplier |

**Returns:** `int` — new snapshot ID, or -1 if no compaction needed.

---

## Optimistic Concurrency Control (OCC)

All write operations use optimistic concurrency control. When a transaction commits, it validates against the latest catalog state and raises `TransactionConflictError` if a conflict is detected.

### Parameters

The core writer (`DuckLakeCatalogWriter`) accepts these OCC parameters:

| Parameter | Default | Description |
|-----------|---------|-------------|
| `max_retries` | `3` | Maximum number of transaction-level retries on conflict |
| `retry_wait_ms` | `100` | Initial wait between retries (milliseconds) |
| `retry_backoff` | `2.0` | Exponential backoff multiplier for retry wait |
| `max_snapshot_retries` | `5` | Max retries on duplicate snapshot ID (INSERT race) |
| `snapshot_retry_wait_ms` | `50` | Wait between snapshot-level retries (milliseconds) |

### Usage

```python
from ducklake_polars import write_ducklake
from ducklake_core._writer import TransactionConflictError

# Automatic retry (default)
write_ducklake(df, "catalog.ducklake", "users", mode="append",
    max_retries=5, retry_wait_ms=200)

# Manual handling
try:
    write_ducklake(df, "catalog.ducklake", "users", mode="append", max_retries=0)
except TransactionConflictError as e:
    print(f"Conflict: {e}")
```

---

## Streaming: `DuckLakeStreamWriter`

```python
class DuckLakeStreamWriter:
    def __init__(
        self,
        path: str | Path,
        table: str,
        *,
        schema: str = "main",
        data_path: str | Path | None = None,
        flush_threshold: int = 10_000,
        compact_on_close: bool = True,
        schema_evolution: str = "strict",
    ): ...
```

Buffered streaming writer for micro-batch ingestion. Accumulates rows and auto-flushes when the buffer exceeds `flush_threshold` rows. Compacts on close if `compact_on_close=True`.

| Method | Description |
|--------|-------------|
| `.append(df)` | Add DataFrame to buffer; auto-flushes at threshold |
| `.flush()` | Write buffered data to DuckLake |
| `.close()` | Flush + optional compaction |
| `.total_rows` | Total rows written (flushed + buffered) |
| `.flush_count` | Number of flushes performed |

Can be used as a context manager.

---

## Catalog Inspection: `DuckLakeCatalog`

```python
class DuckLakeCatalog:
    def __init__(self, path: str | Path, *, data_path: str | Path | None = None): ...
```

Can be used as a context manager. All methods return `pl.DataFrame`.

### `snapshots()`

List all snapshots. Columns: `snapshot_id` (Int64), `snapshot_time` (String), `schema_version` (Int64).

### `current_snapshot()`

Latest snapshot ID. Columns: `snapshot_id` (Int64).

### `list_schemas()`

All schemas. Columns: `schema_name` (String).

### `list_tables(schema: str = "main")`

Tables in a schema. Columns: `table_name` (String).

### `table_info(table: str | None = None, schema: str = "main")`

Per-table storage stats. Columns: `table_name`, `column_count`, `file_count`, `delete_file_count`, `estimated_size`, `total_rows`.

### `list_files(table: str, schema: str = "main")`

Data and delete files. Columns: `file_type` ("data"/"delete"), `file_name`, `row_count`, `file_size_bytes`.

### `options()`

Catalog key-value options. Columns: `key` (String), `value` (String).

### `settings()`

Backend type and data path. Columns: `key` (String), `value` (String).

### `table_tags(table)`

Table-level tags. Columns: `key` (String), `value` (String).

### `column_tags(table, column)`

Column-level tags.

### `sort_keys(table)`

Active sort keys with direction and null ordering.

### `table_insertions(table, *, start_version, end_version, schema)`

Rows inserted between two snapshot versions. Returns DataFrame with `snapshot_id` column plus all table columns.

### `table_deletions(table, *, start_version, end_version, schema)`

Rows deleted between two snapshot versions.

### `table_changes(table, *, start_version, end_version, schema)`

Combined insertions and deletions with a `change_type` column (`"insert"` or `"delete"`).

---

## Standalone Catalog Functions

These functions provide catalog inspection without the `DuckLakeCatalog` class:

```python
from ducklake_polars import list_schemas, list_tables, list_views, list_snapshots, catalog_info, get_view, table_info

list_schemas("catalog.ducklake")
list_tables("catalog.ducklake", schema="main")
list_views("catalog.ducklake")
list_snapshots("catalog.ducklake", limit=20)
catalog_info("catalog.ducklake")
get_view("catalog.ducklake", "my_view")
table_info("catalog.ducklake", "users")
```
