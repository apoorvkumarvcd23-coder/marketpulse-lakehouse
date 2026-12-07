# MarketPulse local batch release acceptance

This release covers historical, one-minute BTCUSDT, ETHUSDT and SOLUSDT data
in a local warehouse. The online path downloads public daily archives. The
offline path uses checksummed synthetic archives and the same validation, merge,
snapshot, analytics and dashboard code.

## Reproduce the pipeline

```sh
uv sync --locked --group analytics
uv run marketpulse doctor
uv run marketpulse make-fixture --date 2024-01-01 --output-dir data/fixture
uv run marketpulse batch-day --date 2024-01-01 --fixture-dir data/fixture
uv run marketpulse batch-day --date 2024-01-01 --fixture-dir data/fixture
uv run --group analytics python scripts/build_dbt.py --root data/batch --output artifacts/dbt-run
uv run streamlit run src/marketpulse/dashboard.py --server.address 127.0.0.1
```

The Streamlit view shows the current trusted warehouse snapshot. dbt opens that
snapshot read-only and generates a separate analytics warehouse and catalog.
Use a new dbt output directory for each build.

## Data dictionary and lineage

| Layer | Grain and fields | Ownership |
| --- | --- | --- |
| Raw ZIP and checksum | One archive and SHA-256 record per UTC day and symbol | Public source or explicit synthetic fixture |
| Typed candles | `(symbol, interval, open_time)` key with UTC opening and closing times, exact decimal OHLC/volume/quote volume, integer trade count | Pydantic validation followed by the bounded dlt merge |
| Provenance | Source file URL, checksum, ingestion run ID and time stay attached to each candle | Batch writer |
| Serving snapshot | DuckDB and Parquet partitions keyed by symbol and UTC date. Exact physical schema, distinct keys and full-row equality checked before the current pointer moves | `batch.py`, `parquet.py` |
| dbt staging | Full typed rows and provenance from the read-only attachment | `stg_candles.sql` |
| dbt daily mart | Symbol and UTC day. OHLC, volume, observed return, adjacent-minute log-return volatility, completeness and latest event/ingestion timestamps | `daily_market.sql` |
| Dashboard | One selected symbol/day, bounded hour filter and chart metric | Read-only Streamlit with snapshot-keyed caching |

Chart display converts decimal price and volume to floating point at the last
query boundary. Warehouse and dbt input values remain exact decimals.

## Verification and recovery

- Core data contracts, declared time units, checksum failure, typed-row rejection
  and previous-snapshot protection run in the offline browser fixture job.
- Replaying the same archive preserves unique candle keys. Explicit bounded
  backfill can correct an older candle without forward-cursor skipping.
- The interrupted-writer test kills a child after it exports Parquet but before
  verification and publication. Another writer is rejected while the lock is
  held. After the child dies, replay produces 18 unique fixture rows and the
  previously trusted files retain their checksums.
- Sample manifest updates are serialized. An unchanged record can merge another
  source's newer state, and a stale change to the same source is rejected. Keep
  the lock file in place. The OS releases ownership when a process exits.
- The dbt integration runs both models and generated documentation and compares
  their rows against an independent reference. The fixture warehouse remains
  read-only and its files retain their checksums.
- The [public month](PUBLIC_MONTH_BACKFILL.md) reconciled 133,920 real candles in
  93 partitions from 186 source files. It retained 445,280,464 bytes across daily
  snapshots, with 6,375,453 accepted source payload bytes and 479.36 seconds of
  local elapsed time. Interrupted month runs preserve earlier published days.
- The [query-format benchmark](QUERY_FORMAT_BENCHMARK.md) recorded 424.60 ms CSV
  and 16.70 ms partitioned Parquet median across 180 warm paired queries with
  exact results on a separate synthetic dataset.
- The Linux synthetic export in [this run](https://github.com/apoorvkumarvcd23-coder/marketpulse-lakehouse/actions/runs/47788230429)
  recorded 1.236 seconds for export and verification, 54,995 bytes of traced Python
  allocation and 295,161,856 bytes of process peak RSS including setup. The
  256 MB DuckDB setting is a buffer budget. It does not cap process RSS.

![Synthetic ETH fixture, exact table and display chart](marketpulse-local-release-dashboard.png)

The release is a single-host historical pipeline. Snapshot retention is manual
and previous published data remains available for inspection. The percentages
and timings describe their measured workloads. Cloud deployment, live streaming
and predictive market signals remain outside this release.
