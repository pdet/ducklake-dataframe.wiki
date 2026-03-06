# Benchmarks

Performance benchmarks for ducklake-dataframe, measured on an ARM64 server (4 cores, 7.6 GiB RAM). Results collected on March 6, 2026 using Polars 1.38.1, PyArrow 23.0.1, DuckDB 1.4.4, and PyIceberg 0.11.1.

All benchmarks use temporary directories and clean up after themselves. Use `--output results.json` on any benchmark to save structured results for tracking over time.

---

## 1. Read/Write Performance (Polars vs Arrow vs Pandas)

**100,000 rows × 10 columns** — measures ducklake-dataframe performance across output formats.

```
python benchmarks/bench_read_write.py --rows 100000
```

### Write (into DuckLake)

| Format | Time (s) | Rows/s |
|--------|----------|--------|
| Polars | 0.100 | 1,002,302 |
| Arrow | 0.098 | 1,021,444 |
| Pandas | 0.097 | 1,036,039 |

Write performance is comparable across all formats — the bottleneck is Parquet serialization and catalog I/O, not the DataFrame conversion.

### Read (from DuckLake)

| Format | Time (s) | Rows/s |
|--------|----------|--------|
| Polars | 0.021 | 4,657,147 |
| Arrow | 0.017 | 5,870,008 |
| Pandas | 0.025 | 3,926,504 |

Arrow is fastest (no conversion needed from internal representation). Polars and Pandas add a thin conversion layer.

### Scan + Filter (5 files, 10% selectivity)

| Format | Time (s) | Rows/s |
|--------|----------|--------|
| **Polars (lazy)** | **0.007** | **14,224,559** |
| Arrow (post-filter) | 0.009 | 11,010,351 |
| Pandas (post-filter) | 0.012 | 8,556,311 |

Polars' lazy `scan_ducklake()` pushes predicates down to the Parquet reader and prunes files using column statistics. Arrow and Pandas must read all data first, then filter.

### Aggregation (group by 100 keys)

| Format | Time (s) | Rows/s |
|--------|----------|--------|
| **Polars** | **0.010** | **9,624,841** |
| Arrow | 0.024 | 4,103,619 |
| Pandas | 0.018 | 5,669,808 |

Polars' vectorized group-by is 1.7–2.3× faster than Arrow/Pandas for aggregation workloads.

### Multi-file Read

| Files | Polars (rows/s) | Arrow (rows/s) | Pandas (rows/s) |
|-------|-----------------|-----------------|------------------|
| 10 | 14,333,352 | 9,098,991 | 9,159,733 |
| 50 | 9,314,780 | 5,206,332 | 6,706,745 |

Read performance degrades gracefully with file count. Polars maintains a consistent advantage through parallel file scanning.

---

## 2. Streaming Ingestion — DuckLake vs Iceberg

**100 batches × 1,000 rows = 100,000 total rows** — simulates a streaming workload with many small appends.

```
python benchmarks/bench_streaming.py --batches 100 --batch-size 1000
```

| Scenario | DuckLake | Iceberg | Speedup |
|----------|----------|---------|---------|
| Streaming Append | 1.103s (90,631 rows/s) | 9.078s (11,015 rows/s) | **8.2×** |
| Read-After-Write | 0.322s (62,059 rows/s) | 2.071s (9,659 rows/s) | **6.4×** |
| Scan + Filter | 0.021s (4,660,177 rows/s) | 0.633s (157,864 rows/s) | **29.5×** |
| Aggregation | 0.020s (4,997,993 rows/s) | 0.547s (182,815 rows/s) | **27.3×** |
| Compaction | 0.115s (100→1 files) | N/A (not in PyIceberg) | — |
| Time Travel | 0.003s | 0.011s | **3.6×** |

### Key Takeaways

- **Streaming append**: DuckLake's SQLite-based catalog is significantly faster for many small commits than Iceberg's JSON/Avro manifest approach.
- **Scan after streaming**: With 100 small files, DuckLake + Polars lazy scan is **29× faster** due to native Parquet pushdown vs. PyIceberg's manifest planning overhead.
- **Compaction**: DuckLake's `rewrite_data_files` merged 100 files into 1 in 0.115s. PyIceberg doesn't expose compaction in its Python API.

---

## 3. Schema Evolution — DuckLake vs Iceberg

**50 schema changes, 100,000 rows** — measures DDL operation cost and read performance after many schema evolution steps.

```
python benchmarks/bench_schema_evolution.py --evolutions 50 --rows 100000
```

| Scenario | DuckLake | Iceberg | Speedup |
|----------|----------|---------|---------|
| Add Column (50×) | 0.255s (196 ops/s) | 5.008s (10 ops/s) | **19.6×** |
| Read After Evolution | 0.016s (6.3M rows/s) | 0.044s (2.3M rows/s) | **2.8×** |
| Rename Column (50×) | 0.271s (184 ops/s) | 26.967s (2 ops/s) | **99.5×** |
| Read After Renames | 0.070s (1.4M rows/s) | 0.028s (3.6M rows/s) | 0.4× (Iceberg faster) |
| Schema Churn (50 cycles) | 0.527s (190 ops/s) | 3.730s (27 ops/s) | **7.1×** |
| Wide Table Projection (200→5 cols) | 0.015s (6.5M rows/s) | 0.030s (3.3M rows/s) | **2.0×** |

### Key Takeaways

- **DDL operations**: DuckLake's SQLite catalog makes schema changes nearly instant. Iceberg rewrites JSON metadata files for each change, making rename 99× slower at 50 operations.
- **Read after renames**: Iceberg is faster here because it uses field IDs in Parquet metadata natively, while DuckLake needs to resolve name mappings from the catalog. This is the one scenario where Iceberg wins.
- **Wide table projection**: DuckLake is 2× faster at projecting 5 columns from a 200-column table thanks to Polars' native column pruning.

---

## 4. DML Operations — DuckLake vs Iceberg

**100,000 rows, 20 delete rounds** — compares delete, update, merge, and the impact of accumulated delete files.

```
python benchmarks/bench_dml.py --rows 100000 --delete-rounds 20
```

| Scenario | DuckLake | Iceberg | Speedup |
|----------|----------|---------|---------|
| Selective Delete (10%) | 0.082s (1.2M rows/s) | 0.117s (855K rows/s) | **1.4×** |
| Read After Delete | 0.020s (4.5M rows/s) | 0.023s (3.9M rows/s) | **1.2×** |
| Bulk Update (20%) | 0.098s (1.0M rows/s) | 0.097s (1.0M rows/s) | ~1.0× |
| Upsert Merge (50% overlap) | 0.635s (157K rows/s) | 6.911s (14K rows/s) | **10.9×** |
| Delete Cascade (20 rounds) | 2.403s (42K rows/s) | 5.527s (18K rows/s) | **2.3×** |

### Read Degradation & Compaction (DuckLake only)

| Scenario | Time (s) | Rows/s |
|----------|----------|--------|
| Read before compaction (20 delete rounds) | 0.014 | 5,322,126 |
| Read after compaction | 0.008 | 9,061,919 |

Compaction improves read throughput by **1.7×** after 20 rounds of deletes.

### Key Takeaways

- **Upsert/Merge**: DuckLake is **11× faster** because it performs atomic delete + insert in a single snapshot, while Iceberg must scan all data, compute diffs, and rewrite.
- **Bulk update**: Essentially tied — both systems need to read, modify, and write the affected rows.
- **Delete cascade**: DuckLake uses lightweight position-delete files (Iceberg-compatible format), avoiding the need to rewrite data files for each delete.
- **Compaction matters**: After many deletes, accumulated delete files slow reads by ~1.7×. A single `rewrite_data_files` call recovers full read performance.

---

## 5. Catalog & Metadata — DuckLake vs Iceberg

**100 snapshots, 50,000 rows** — pure metadata operations that hit the catalog, not data files.

```
python benchmarks/bench_catalog.py --snapshots 100 --rows 50000
python benchmarks/bench_backends.py --rows 100000 --appends 50
```

| Scenario | DuckLake | Iceberg | Speedup |
|----------|----------|---------|---------|
| Cold Start (create→read) | 0.327s | 0.474s | **1.4×** |
| Snapshot History (100 snapshots) | 0.002s | 0.006s | **2.9×** |
| Multi-Table List (100 tables) | 0.001s | 0.003s | **2.8×** |
| Partition Pruning (1/20) | 0.011s (8.9M rows/s) | 0.036s (2.8M rows/s) | **3.2×** |
| Time Travel (snapshot 50/100) | 0.010s (2.5M rows/s) | 0.256s (99K rows/s) | **26.0×** |

### Key Takeaways

- **Time travel**: DuckLake is **26× faster** at reading historical snapshots. DuckLake stores all snapshot metadata in SQLite with indexed lookups; Iceberg must traverse a chain of manifest files.
- **Partition pruning**: DuckLake's catalog stores partition statistics directly, enabling fast pruning without reading manifests. 3.2× faster for a 1-of-20 partition filter.
- **Catalog operations**: Listing tables and snapshots is 2–3× faster through direct SQLite queries vs. Iceberg's file-based catalog.

---

## 6. Catalog Backend Comparison — SQLite vs DuckDB

**100,000 rows, 50 appends** — compares DuckLake performance when using SQLite vs DuckDB as the metadata catalog database. PostgreSQL requires a running server (use `--pg-dsn` to include it).

```
python benchmarks/bench_backends.py --rows 100000 --appends 50
python benchmarks/bench_backends.py --pg-dsn "postgresql://user:pass@localhost/db"
```

| Scenario | SQLite | DuckDB | SQLite Speedup |
|----------|--------|--------|----------------|
| Cold Start | 0.255s (393K rows/s) | 0.432s (232K rows/s) | **1.7×** |
| Sequential Writes (50) | 0.582s (172K rows/s) | 8.601s (12K rows/s) | **14.8×** |
| Read After 50 Appends | 0.015s (6.5M rows/s) | 0.067s (1.5M rows/s) | **4.4×** |
| Schema Evolution (30+30) | 0.323s (186 ops/s) | 5.738s (10 ops/s) | **17.8×** |
| Scan + Filter | 0.008s (12.4M rows/s) | 0.048s (2.1M rows/s) | **5.9×** |
| Snapshot History | 0.006s | 0.040s | **6.4×** |
| Mixed Workload (20 cycles) | 0.373s (268K rows/s) | 4.299s (23K rows/s) | **11.5×** |

### Key Takeaways

- **SQLite is the fastest backend** across every scenario, from 1.7× to 17.8× faster than DuckDB.
- **Sequential writes** show the largest gap (14.8×) because DuckDB's write-ahead log and MVCC add overhead per commit that SQLite's simpler transaction model avoids.
- **Schema evolution** is 17.8× faster on SQLite — each DDL operation is a lightweight row insert vs. DuckDB's catalog table updates.
- **Read performance** is 4.4× faster because SQLite's indexed B-tree lookups are faster for the small, metadata-heavy queries DuckLake needs.
- **Recommendation**: Use SQLite for single-writer local workloads (the default). Use PostgreSQL for multi-writer or networked deployments where concurrent access is needed. DuckDB as a catalog backend is the slowest option.

> **Note:** All DuckLake vs Iceberg comparisons in this document use the **SQLite backend** (the fastest option) to show DuckLake at its best.

---

## Summary

| Category | DuckLake Advantage | Notable Result |
|----------|--------------------|----------------|
| Catalog Backend (SQLite vs DuckDB) | 4–18× | SQLite is the fastest backend; 18× faster for schema DDL |
| Streaming Ingestion | 6–29× | 29× faster scan after 100 small appends |
| Schema Evolution DDL | 7–99× | 99× faster column rename |
| DML (Merge/Upsert) | 11× | Atomic delete+insert vs read-modify-write |
| Time Travel | 26× | SQLite indexed lookup vs manifest traversal |
| Partition Pruning | 3× | Direct stats in catalog vs manifest parsing |
| Read/Write (baseline) | ~1× | Comparable for simple read/write |

DuckLake's core architectural advantage is its **SQL-database-backed catalog** (SQLite or PostgreSQL). Operations that would require rewriting JSON manifest files in Iceberg — schema changes, snapshot lookups, partition pruning — become simple indexed SQL queries. The tradeoff: Iceberg's file-based catalog is more portable across distributed storage systems.

---

## Environment

| Component | Version |
|-----------|---------|
| Hardware | ARM64, 4 cores, 7.6 GiB RAM |
| OS | Linux 5.15.0-164 |
| Python | 3.11 |
| Polars | 1.38.1 |
| PyArrow | 23.0.1 |
| DuckDB | 1.4.4 |
| PyIceberg | 0.11.1 |
| ducklake-dataframe | v0.4.0 |

## Running the Benchmarks

```bash
# Install dependencies
pip install ducklake-dataframe[polars,pandas] pyiceberg[sql-sqlite]

# Run individual benchmarks
python benchmarks/bench_read_write.py --rows 100000
python benchmarks/bench_streaming.py --batches 100 --batch-size 1000
python benchmarks/bench_schema_evolution.py --evolutions 50 --rows 100000
python benchmarks/bench_dml.py --rows 100000 --delete-rounds 20
python benchmarks/bench_catalog.py --snapshots 100 --rows 50000
python benchmarks/bench_backends.py --rows 100000 --appends 50

# Save results for tracking
python benchmarks/bench_streaming.py --output results.json
```

See [benchmarks/README.md](https://github.com/pdet/ducklake-polars/blob/main/benchmarks/README.md) for full documentation.
