# Local query format benchmark

Run `python scripts/bench_query_formats.py --output query-format.json` with the
locked development environment. It creates a synthetic 31-day, three-symbol
dataset with 133,920 rows, then writes one typed CSV and 93 Hive-partitioned
Parquet files. It checks exact row equality in both directions before timing.
Fifteen symbol/day queries return 24 hourly groups each. After a warm-up round,
12 rounds alternate which format runs first and retain all 180 paired timings.
Every query result must agree with the reference table.

| Windows run, DuckDB 1.5.5, one thread | Raw CSV | Partitioned Parquet |
| --- | ---: | ---: |
| Median query execution and fetch | 424.60 ms | 16.70 ms |
| p95 query execution and fetch | 437.86 ms | 18.99 ms |
| On-disk bytes | 7,353,183 | 1,553,307 |

The measured median reduction was 96.07% for this dataset, machine and query
shape. This is a format-and-layout comparison against scanning one raw CSV.
Parquet can prune symbol/day partitions while the CSV must parse the full file.
It does not isolate the benefit of Parquet from the benefit of partitioning. It
excludes cold OS caches, ingest, conversion, dashboard and network time. The
fixture is synthetic and separate from the verified 4,320-row public-source run.

## Direct Parquet chart reads

`uv run --locked python scripts/bench_chart_routes.py --output chart-routes.json`
compares the `chart-parquet` query with Hive globbing, sorted flat Parquet
with 2,048-row row-group targets, and a persisted DuckDB warehouse table.
Identical inputs cover three symbols and 90 UTC days, with 388,800 synthetic
minute rows and 270 partitions. Nine symbol/hour-window cases run in rotated
order over 12 measured warm rounds after one warm-up round. All 108 paired
comparisons match the oracle exactly. Timing includes DuckDB execution and
Arrow materialization within a shared connection.

| Windows, DuckDB 1.5.5, one thread | Median | p95 |
| --- | ---: | ---: |
| Hive glob | 60.75 ms | 94.23 ms |
| Sorted single Parquet file | 24.43 ms | 37.04 ms |
| Direct Parquet file | 6.16 ms | 9.17 ms |
| DuckDB warehouse table | 4.70 ms | 8.21 ms |

Direct file reads took 89.87% less median time than Hive globbing and
74.80% less than sorted flat Parquet. The DuckDB warehouse was faster.
The [raw timings](chart-route-benchmark-2026-12-09.json) cover an unchanged
query shape. They exclude CLI start-up, input generation, ingestion, export
and cold OS cache effects.
