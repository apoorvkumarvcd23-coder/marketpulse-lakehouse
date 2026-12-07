"""Run and record a bounded range of actual public daily archive batches."""

import argparse
import json
import time
from datetime import date, timedelta
from pathlib import Path

from marketpulse.batch import Source, current_snapshot, run_batch
from marketpulse.planning import plan_range


def run(start: date, end: date, root: Path, max_files: int, max_bytes: int) -> dict:
    plan = plan_range(start, end, max_files=max_files, max_bytes=max_bytes)
    root.mkdir(parents=True, exist_ok=False)
    began = time.perf_counter()
    days = []
    payload_bytes = archive_files = 0
    for offset in range(plan["days"]):
        day = start + timedelta(days=offset)
        report = run_batch(day, root=root, symbols=plan["symbols"])
        snapshot = current_snapshot(root)
        assert snapshot is not None and snapshot.name == report["run_id"]
        expected = 1440 * len(plan["symbols"]) * (offset + 1)
        assert (
            report["stored_rows"] == report["distinct_keys"] == report["parquet_rows"] == expected
        )
        assert report["parquet_audit"]["full_row_multiset_reconciled"]
        for item in report["sources"]:
            source = Source(item["symbol"], day)
            raw = snapshot / "raw" / "source=binance" / f"symbol={source.symbol}" / f"date={day}"
            checksum_bytes = (raw / f"{source.name}.CHECKSUM").stat().st_size
            item["checksum_bytes"] = checksum_bytes
            assert item["checksum_status"] == "verified" and item["accepted"] == 1440
            payload_bytes += item["bytes"] + checksum_bytes
            archive_files += 2
        assert payload_bytes <= plan["planned_max_bytes"] <= max_bytes
        assert archive_files <= plan["file_count"] <= max_files
        days.append(report)
        print(
            f"{day} verified {expected} cumulative candles, {payload_bytes} source bytes",
            flush=True,
        )
    assert archive_files == plan["file_count"]
    return {
        "start": plan["start"],
        "end_exclusive": plan["end_exclusive"],
        "symbols": plan["symbols"],
        "source_files": archive_files,
        "source_payload_bytes": payload_bytes,
        "planned_max_payload_bytes": plan["planned_max_bytes"],
        "budgets": plan["budget"],
        "unique_candles": days[-1]["distinct_keys"],
        "partitions": days[-1]["parquet_audit"]["partitions"],
        "duplicate_rows": sum(item["duplicates"] for report in days for item in report["sources"]),
        "rejected_rows": sum(report["rejected"] for report in days),
        "wall_seconds": time.perf_counter() - began,
        "retained_bytes": sum(path.stat().st_size for path in root.rglob("*") if path.is_file()),
        "daily_reports": days,
        "limits": "Daily snapshots retained. Limits exclude retries, temporary files and RSS.",
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", required=True, type=date.fromisoformat)
    parser.add_argument("--end", required=True, type=date.fromisoformat, help="exclusive UTC day")
    parser.add_argument("--root", required=True, type=Path, help="new batch root")
    parser.add_argument("--max-files", required=True, type=int)
    parser.add_argument("--max-bytes", required=True, type=int)
    parser.add_argument("--output", required=True, type=Path)
    params = parser.parse_args()
    if params.output.exists() or not params.output.parent.is_dir():
        parser.error("report must be a new file under an existing directory")
    report = run(params.start, params.end, params.root, params.max_files, params.max_bytes)
    with params.output.open("x", encoding="utf-8") as handle:
        json.dump(report, handle, indent=2)
        handle.write("\n")


if __name__ == "__main__":
    main()
