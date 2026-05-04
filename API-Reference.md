# API Reference

> 📖 **Canonical reference: [`docs/api.md`](https://github.com/pdet/ducklake-dataframe/blob/main/docs/api.md).** That page is the source of truth for function signatures, parameter defaults, and per-wrapper differences (Polars / Pandas / PySpark). The wiki used to inline a parallel reference, but it kept drifting — this page is now a function index that points back to the canonical doc.

For per-wrapper gaps versus the reference implementation, see [[Compatibility]] (or [`docs/compatibility.md`](https://github.com/pdet/ducklake-dataframe/blob/main/docs/compatibility.md)).

All functions are importable from the matching engine package:

```python
from ducklake_polars  import scan_ducklake, write_ducklake, DuckLakeCatalog  # etc.
from ducklake_pandas  import read_ducklake, write_ducklake, DuckLakeCatalog
from ducklake_pyspark import read_ducklake, write_ducklake
```

---

## Function index

### Reads

| Function | Polars | Pandas | PySpark | Notes |
|---|:-:|:-:|:-:|---|
| `scan_ducklake` | ✅ | — | — | Lazy `pl.LazyFrame` with full pushdown |
| `read_ducklake` | ✅ | ✅ | ✅ | Eager. PySpark takes `spark` as first arg |
| `scan_ducklake_changes` | ✅ | — | — | Lazy CDC |
| `read_ducklake_changes` | ✅ | ✅ | ✅ | CDC. Polars/Pandas use `start_version` / `end_version`; PySpark uses `start_snapshot` / `end_snapshot` |

### Writes / DML

| Function | Polars | Pandas | PySpark | Notes |
|---|:-:|:-:|:-:|---|
| `write_ducklake` | ✅ | ✅ | ✅ | Modes: `"error"`, `"append"`, `"overwrite"`. Supports `schema_evolution="merge"` |
| `create_table_as_ducklake` | ✅ | ✅ | ✅ | Single-snapshot create + insert |
| `delete_ducklake` | ✅ | ✅ | ✅ | Polars: `pl.Expr`; Pandas: callable / `True`; PySpark: `predicate_sql=` |
| `update_ducklake` | ✅ | ✅ | ✅ | Same predicate conventions as delete (PySpark: `predicate_sql=`) |
| `merge_ducklake` | ✅ | ✅ | ✅ | Supports `when_matched_update`, `when_matched_delete`, `when_not_matched_insert`, `when_not_matched_by_source_*` |
| `add_files_ducklake` | ✅ | ✅ | ✅ | Register existing Parquet files |

### DDL

| Function | Polars | Pandas | PySpark | Notes |
|---|:-:|:-:|:-:|---|
| `create_ducklake_table` | ✅ | ✅ | ✅ | Polars: `pl.Schema`; Pandas: `dict[str,str]`; PySpark: `StructType` |
| `drop_ducklake_table` | ✅ | ✅ | ✅ | |
| `rename_ducklake_table` | ✅ | ✅ | ✅ | |
| `create_ducklake_schema` / `drop_ducklake_schema` | ✅ | ✅ | ✅ | `cascade=True` on drop |
| `create_ducklake_view` / `drop_ducklake_view` | ✅ | ✅ | ✅ | `or_replace=True` on create |
| `alter_ducklake_add_column` | ✅ | ✅ | ✅ | Optional `default=` |
| `alter_ducklake_drop_column` | ✅ | ✅ | ✅ | |
| `alter_ducklake_rename_column` | ✅ | ✅ | ✅ | |
| `alter_ducklake_set_type` | ✅ | ✅ | ✅ | DuckDB type string |
| `alter_ducklake_set_partitioned_by` | ✅ | ✅ | ✅ | Identity / `year` / `month` / `day` / `hour` transforms |
| `alter_ducklake_set_sort_keys` / `alter_ducklake_reset_sort_keys` | ✅ | ✅ | ✅ | ASC / DESC, NULLS FIRST / LAST |

### Tags

| Function | Polars | Pandas | PySpark |
|---|:-:|:-:|:-:|
| `set_ducklake_table_tag` / `delete_ducklake_table_tag` | ✅ | ✅ | ✅ |
| `set_ducklake_column_tag` / `delete_ducklake_column_tag` | ✅ | ✅ | ✅ |

### Maintenance

| Function | Polars | Pandas | PySpark |
|---|:-:|:-:|:-:|
| `expire_snapshots` | ✅ | ✅ | ✅ |
| `vacuum_ducklake` | ✅ | ✅ | ✅ |
| `rewrite_data_files_ducklake` | ✅ | ✅ | ✅ |
| `merge_adjacent_files_ducklake` (v1.0+) | ✅ | ✅ | ❌ |
| `cleanup_old_files_ducklake` | ✅ | ✅ | ❌ |
| `delete_orphaned_files_ducklake` | ✅ | ✅ | ❌ |

### Macros & options (DuckLake v1.0+)

| Function | Polars | Pandas | PySpark |
|---|:-:|:-:|:-:|
| `create_ducklake_macro` / `drop_ducklake_macro` | ✅ | ✅ | ❌ |
| `set_ducklake_option` | ✅ | ✅ | ❌ |

### Streaming

| Symbol | Polars | Pandas | PySpark |
|---|:-:|:-:|:-:|
| `DuckLakeStreamWriter` | ✅ | ✅ | ❌ |

### Catalog inspection

| Symbol | Polars | Pandas | PySpark |
|---|:-:|:-:|:-:|
| `DuckLakeCatalog` (class) | ✅ | ✅ | ❌ |
| `list_schemas` / `list_tables` / `list_views` | ✅ | ✅ | ✅ |
| `list_snapshots` / `snapshot_changes` / `catalog_info` | ✅ | ✅ | ✅ |
| `get_view` / `table_info` | ✅ | ✅ | ✅ |

### Utility

| Symbol | Polars | Pandas | PySpark |
|---|:-:|:-:|:-:|
| `migrate_catalog` (v0.3 / v0.4 → v1.0) | ✅ | ✅ | ✅ |
| `TransactionConflictError` | ✅ | ✅ | ✅ |
| `UnsupportedUnionTypeError` | ✅ | — | — |

---

## Quickstart

```python
import polars as pl
from ducklake_polars import write_ducklake, scan_ducklake, DuckLakeCatalog

# Write
df = pl.DataFrame({"id": [1, 2, 3], "name": ["Alice", "Bob", "Carol"]})
write_ducklake(df, "catalog.ducklake", "users", mode="error")

# Read (lazy)
result = scan_ducklake("catalog.ducklake", "users").filter(pl.col("id") > 1).collect()

# Inspect
DuckLakeCatalog("catalog.ducklake").snapshots()
```

For Pandas examples see [[Examples]]; for PySpark see [[PySpark]]; for full method-by-method signatures with all parameters and defaults see [`docs/api.md`](https://github.com/pdet/ducklake-dataframe/blob/main/docs/api.md).
