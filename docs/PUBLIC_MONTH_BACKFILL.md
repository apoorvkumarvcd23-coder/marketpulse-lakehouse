# January 2025 public archive backfill

The recorded run loaded BTCUSDT, ETHUSDT and SOLUSDT one-minute candles for
2025-01-01 through 2025-01-31 UTC. It fetched 93 archives and 93 checksum files
from the public Binance archive. Every daily batch verified the archive
checksum, parsed the minute candles and reconciled the full DuckDB/Parquet rows
before publishing. The final snapshot contained 133,920 unique candles in 93
partitions. The run reported zero duplicate input rows and zero rejected rows.

```sh
uv run python scripts/backfill_public_range.py --start 2025-01-01 --end 2025-02-01 \
  --root artifacts/january-run --max-files 186 --max-bytes 97612800 \
  --output artifacts/january-report.json
```

Create `artifacts/` first and point `--root` to a new directory. The planner
checks archive count and payload limits before creating that directory. The
existing daily downloader enforces per-file limits. Completed individual days
remain published if a later day fails. The command requires a fresh root for a
new range run. Restart a failed day with the existing daily entry point.

On the recorded Windows machine the run took 479.36 seconds, retained
445,280,464 bytes across 31 snapshots, and saved 6,375,453 bytes of public ZIP
and checksum payloads. Payload bytes exclude protocol overhead, failed attempts,
and any repeated transfers. Retained size excludes transient spill. The run
provides local one-month verification and one elapsed-time observation.

The [receipt](public-month-2026-12-07.json) records every date, per-source
checksum, payload size and row count. The query-format benchmark uses a separate
synthetic workload and its result does not describe these ingestion timings.
