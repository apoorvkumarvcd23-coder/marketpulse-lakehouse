"""Actual synthetic cursor isolation and older/corrected daily CLI backfills."""

from __future__ import annotations

import argparse
import hashlib
import json
import platform
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID
from zipfile import ZIP_DEFLATED, ZipFile

import duckdb
from demo_batch import cli, trusted_bytes

from marketpulse.batch import current_snapshot, plan
from marketpulse.contracts import MarketCandle
from marketpulse.ingestion.checksum import sha256_file
from marketpulse.ingestion.dlt_candles import load_incremental_candles


def candle(symbol: str, minute: int) -> MarketCandle:
    start = datetime(2024, 1, 1, tzinfo=UTC) + timedelta(minutes=minute)
    return MarketCandle(
        symbol=symbol,
        interval="1m",
        open_time=start,
        close_time=start + timedelta(seconds=59, milliseconds=999),
        open="100",
        high="103",
        low="99",
        close="101",
        volume="2.5",
        quote_volume="250",
        trade_count=10,
        source_file="synthetic-cursor-fixture",
        checksum="a" * 64,
        ingestion_time=datetime(2026, 1, 1, tzinfo=UTC),
        run_id=UUID("f7ec9eae-7d31-4171-b039-0269c8d1c6e4"),
    )


def content(database: Path, typed=False) -> dict:
    table = "typed_candles" if typed else "market_candles"
    with duckdb.connect(str(database), read_only=True) as db:
        db.execute("SET TimeZone='UTC'")
        rows = db.execute(
            f"SELECT symbol, interval, open_time, close FROM marketpulse_data.{table} "
            "ORDER BY symbol, interval, open_time"
        ).fetchall()
        keys = db.execute(
            f"SELECT COUNT(DISTINCT (symbol, interval, open_time)) FROM marketpulse_data.{table}"
        ).fetchone()[0]
    assert len(rows) == keys
    return {
        "rows": len(rows),
        "distinct_keys": keys,
        "business_rows": [list(map(str, row)) for row in rows],
        "content_sha256": hashlib.sha256(json.dumps(rows, default=str).encode()).hexdigest(),
    }


def worker(input_path: Path):
    operation = json.loads(input_path.read_text())
    result = load_incremental_candles(
        [candle(symbol, minute) for symbol, minute in operation["rows"]],
        destination_path=Path(operation["destination"]),
    )
    print(json.dumps({"submitted_rows": result.submitted_rows, "load_ids": result.load_ids}))


def demonstrate(out: Path) -> dict:
    out.mkdir(parents=True, exist_ok=False)
    database = out / "incremental.duckdb"
    operations = [
        ("later-btc", [["BTCUSDT", 1440], ["BTCUSDT", 1441]], 2),
        ("earlier-eth", [["ETHUSDT", 0], ["ETHUSDT", 1]], 4),
        ("same-time-sol", [["SOLUSDT", 1441]], 5),
        (
            "mixed-overlap",
            [
                ["ETHUSDT", 2],
                ["BTCUSDT", 1442],
                ["SOLUSDT", 1442],
                ["BTCUSDT", 1441],
                ["ETHUSDT", 1],
                ["SOLUSDT", 1441],
            ],
            8,
        ),
        ("exact-replay", [["SOLUSDT", 1442], ["ETHUSDT", 2], ["BTCUSDT", 1442]], 8),
        ("older-same-partition-needs-bounded-mode", [["BTCUSDT", 0]], 8),
    ]
    incremental = []
    for name, rows, expected in operations:
        path = out / (name + ".json")
        path.write_text(json.dumps({"destination": str(database), "rows": rows}))
        run = subprocess.run(
            [sys.executable, str(Path(__file__).resolve()), "--worker", str(path)],
            capture_output=True,
            text=True,
            timeout=180,
        )
        assert run.returncode == 0, run.stderr[-2000:]
        state = content(database)
        assert state["rows"] == expected
        incremental.append({"case": name, "load": json.loads(run.stdout), **state})
    assert incremental[3]["content_sha256"] == incremental[4]["content_sha256"]
    assert incremental[4]["content_sha256"] == incremental[5]["content_sha256"]
    saved = json.loads((out / ".dlt/marketpulse_local_candles/state.json").read_text())
    resources = saved["sources"]["marketpulse_local_candles"]["resources"]
    cursors = {key: row["incremental"]["open_time"]["last_value"] for key, row in resources.items()}
    assert cursors == {
        "market_candles_btcusdt_1m": "2024-01-02T00:02:00Z",
        "market_candles_ethusdt_1m": "2024-01-01T00:02:00Z",
        "market_candles_solusdt_1m": "2024-01-02T00:02:00Z",
    }
    fixtures, root = out / "fixtures", out / "bounded"
    for day in ["2025-01-01", "2024-01-01"]:
        cli("make-fixture", "--date", day, "--output-dir", str(fixtures))
    bounded = []
    previous_snapshots = []
    steps = [
        ("later-btc", "2025-01-01", "BTCUSDT", 3),
        ("earlier-eth", "2024-01-01", "ETHUSDT", 6),
        ("older-same-btc", "2024-01-01", "BTCUSDT", 9),
        ("overlap-replay", "2024-01-01", "ETHUSDT", 9),
        ("older-correction", "2024-01-01", "ETHUSDT", 9),
        ("corrected-replay", "2024-01-01", "ETHUSDT", 9),
    ]
    for name, day, symbol, expected in steps:
        if name == "older-correction":
            source = plan(datetime.fromisoformat(day).date(), [symbol])[0]
            archive = fixtures / source.name
            with ZipFile(archive) as zipped:
                member = source.name[:-4] + ".csv"
                text = zipped.read(member).decode()
            with ZipFile(archive, "w", compression=ZIP_DEFLATED) as zipped:
                zipped.writestr(member, text.replace(",101,2.5,", ",102,2.5,"))
            archive.with_name(archive.name + ".CHECKSUM").write_text(
                f"{sha256_file(archive)}  {archive.name}\n"
            )
        report = cli(
            "batch-day",
            "--date",
            day,
            "--symbols",
            symbol,
            "--root",
            str(root),
            "--fixture-dir",
            str(fixtures),
        )
        snapshot = current_snapshot(root)
        state = content(snapshot / "warehouse.duckdb", typed=True)
        assert (
            report["stored_rows"] == report["distinct_keys"] == report["parquet_rows"] == expected
        )
        assert state["rows"] == expected
        assert report["parquet_audit"]["rows"] == expected
        bounded.append({"case": name, "report": report, **state})
        for old, hashes in previous_snapshots:
            assert all(sha256_file(old / key) == digest for key, digest in hashes.items())
        previous_snapshots.append((snapshot, trusted_bytes(root)["snapshot_files"]))
    assert bounded[2]["content_sha256"] == bounded[3]["content_sha256"]
    assert bounded[4]["content_sha256"] == bounded[5]["content_sha256"]
    assert bounded[3]["content_sha256"] != bounded[4]["content_sha256"]
    corrected = [
        row
        for row in bounded[-1]["business_rows"]
        if row[:3] == ["ETHUSDT", "1m", "2024-01-01 00:00:00+00:00"]
    ]
    assert len(corrected) == 1 and corrected[0][3] == "102.00000000"
    return {
        "status": "passed",
        "recorded_at_utc": datetime.now(UTC).isoformat(),
        "platform": platform.system(),
        "python": platform.python_version(),
        "execution": (
            "Actual separate Python processes, dlt, DuckDB and daily archive CLI; "
            "no data-service mocks"
        ),
        "incremental": incremental,
        "partition_cursors": cursors,
        "bounded": bounded,
        "all_previous_snapshot_file_bytes_preserved": True,
        "limits": (
            "Synthetic small fixtures; per-partition forward cursor excludes older rows "
            "and corrections. Use explicit bounded daily mode for those. First scoped load "
            "ignores old global resource state and merges submitted keys. "
            "No multiwriter, month-resource, dbt or v1 release claim."
        ),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    choice = parser.add_mutually_exclusive_group(required=True)
    choice.add_argument("--worker", type=Path)
    choice.add_argument("--artifacts", type=Path)
    args = parser.parse_args()
    if args.worker:
        worker(args.worker)
    else:
        report = demonstrate(args.artifacts.resolve())
        (args.artifacts / "backfill.json").write_text(json.dumps(report, indent=2) + "\n")
        print(
            json.dumps(
                {
                    "status": report["status"],
                    "incremental_processes": 6,
                    "bounded_cli_runs": 6,
                    "final_keys": report["bounded"][-1]["rows"],
                }
            )
        )


if __name__ == "__main__":
    main()
