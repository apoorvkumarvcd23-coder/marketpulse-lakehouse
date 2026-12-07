"""Offline synthetic history export; not a month of downloaded exchange data."""

from __future__ import annotations

import argparse
import json
import platform
import sys
import time
import tracemalloc
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

from marketpulse.parquet import SCHEMA, configure, export_partitioned, validate_export


def peak_linux_rss_bytes() -> int | None:
    if not sys.platform.startswith("linux"):
        return None
    import resource

    return int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss) * 1024


def demonstrate() -> dict:
    with TemporaryDirectory(prefix="marketpulse-parquet-demo-") as directory:
        root = Path(directory)
        database = root / "history.duckdb"
        with duckdb.connect(str(database)) as db:
            configure(db, root / "spill")
            db.execute("CREATE SCHEMA marketpulse_data")
            db.execute(
                "CREATE TABLE marketpulse_data.typed_candles ("
                + ",".join(name + " " + kind for name, kind in SCHEMA.items())
                + ")"
            )
            db.execute("""
                INSERT INTO marketpulse_data.typed_candles
                SELECT symbol,'1m',ts,ts+INTERVAL '59.999999 seconds',
                       100.00000001,103,99,102,2.5,250,10,
                       'synthetic://partition-history','synthetic-checksum',
                       'synthetic-run',TIMESTAMPTZ '2026-01-01 00:00:00+00',
                       CAST(ts AT TIME ZONE 'UTC' AS DATE)
                FROM unnest(['BTCUSDT','ETHUSDT','SOLUSDT']) s(symbol),
                     generate_series(TIMESTAMPTZ '2025-01-01 00:00:00+00',
                        TIMESTAMPTZ '2025-01-31 23:59:00+00',INTERVAL '1 minute') t(ts)
            """)
            tracemalloc.start()
            started = time.perf_counter()
            export_partitioned(db, root / "parquet")
        audit = validate_export(database, root / "parquet", root / "reconcile-spill")
        elapsed = time.perf_counter() - started
        _, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        assert audit["rows"] == audit["distinct_keys"] == 133920
        assert audit["partitions"] == audit["files"] == 93
        assert peak < 8 * 1024**2, "Python allocation regression in synthetic export/reconciliation"
        return {
            "status": "passed",
            "kind": "offline synthetic SQL history export",
            "recorded_at_utc": datetime.now(UTC).isoformat(),
            "platform": platform.system(),
            "duckdb_version": duckdb.__version__,
            "synthetic_days": 31,
            "symbols": 3,
            "audit": audit,
            "elapsed_seconds": round(elapsed, 3),
            "python_tracemalloc_peak_bytes": peak,
            "linux_process_peak_rss_bytes": peak_linux_rss_bytes(),
            "python_peak_budget_bytes": 8 * 1024**2,
            "limits": "Tracemalloc excludes DuckDB/native allocations and source creation. "
            "Linux process peak RSS includes native allocations and setup. "
            "256MB is DuckDB's buffer setting, not an RSS/process cap. Single-run elapsed time "
            "is not a throughput benchmark. No source downloads, ingestion-month "
            "or dlt resource claim.",
        }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    report = demonstrate()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
