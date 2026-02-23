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
) -> tuple[int, int]
```

Merge (upsert) a source DataFrame into a target table. Implemented as delete + insert in a single snapshot.

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `source_df` | `pl.DataFrame` | required | Source data |
| `on` | `str \| list[str]` | required | Join key column(s) |
| `when_matched_update` | `dict \| bool \| None` | `None` | `None` = no update, `True` = replace with source, `dict` = specific column updates |
| `when_not_matched_insert` | `bool` | `True` | Insert unmatched source rows |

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

### `table_insertions(table, *, start_version, end_version, schema)`

Rows inserted between two snapshot versions. Returns DataFrame with `snapshot_id` column plus all table columns.

### `table_deletions(table, *, start_version, end_version, schema)`

Rows deleted between two snapshot versions.

### `table_changes(table, *, start_version, end_version, schema)`

Combined insertions and deletions with a `change_type` column (`"insert"` or `"delete"`).
