"""Run dbt on a real fixture-backed publication and verify source preservation."""

import argparse
import hashlib
import json
import math
import statistics
import subprocess
import sys
from itertools import pairwise
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

from marketpulse.batch import current_snapshot


def inventory(root: Path) -> dict:
    return {
        path.relative_to(root).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def demonstrate(directory: Path) -> dict:
    root, fixture, output = (directory / name for name in ("batch", "fixtures", "dbt"))
    day = "2025-01-01"
    cli = [sys.executable, "-m", "marketpulse.cli"]
    subprocess.run([*cli, "make-fixture", "--date", day, "--output-dir", str(fixture)], check=True)
    subprocess.run(
        [*cli, "batch-day", "--date", day, "--root", str(root), "--fixture-dir", str(fixture)],
        check=True,
    )
    snapshot = current_snapshot(root)
    assert snapshot is not None
    before = inventory(root)
    script = Path(__file__).with_name("build_dbt.py")
    subprocess.run(
        [sys.executable, str(script), "--root", str(root), "--output", str(output)], check=True
    )
    assert before == inventory(root), "dbt changed trusted source bytes"
    with duckdb.connect(str(snapshot / "warehouse.duckdb"), read_only=True) as source:
        expected = source.execute("""
            SELECT symbol, interval, open_time, close_time, trade_date,
                   open, high, low, close, volume, quote_volume, trade_count,
                   source_file, checksum, run_id, ingestion_time
            FROM marketpulse_data.typed_candles ORDER BY symbol, interval, open_time
        """).fetchall()
    with duckdb.connect(str(output / "marketpulse_analytics.duckdb"), read_only=True) as target:
        observed = target.execute("""
            SELECT * FROM analytics.stg_candles ORDER BY symbol, interval, open_time
        """).fetchall()
        summaries = target.execute("""
            SELECT symbol, candle_count, completeness, total_volume, observed_open_to_close_return,
                   minute_log_return_volatility, latest_candle_at, latest_ingested_at,
                   first_open, high, low, last_close
            FROM analytics.daily_market ORDER BY symbol
        """).fetchall()
    assert observed == expected and len(observed) == 9
    assert len(summaries) == 3
    for summary in summaries:
        symbol, count, completeness, volume, change, volatility, latest, ingested, *ohlc = summary
        candles = [row for row in expected if row[0] == symbol]
        assert count == len(candles) == 3 and math.isclose(completeness, count / 1440)
        assert volume == sum(row[9] for row in candles)
        assert ohlc == [
            candles[0][5],
            max(row[6] for row in candles),
            min(row[7] for row in candles),
            candles[-1][8],
        ]
        assert math.isclose(change, float(candles[-1][8] / candles[0][5] - 1))
        minute_returns = [math.log(float(b[8] / a[8])) for a, b in pairwise(candles)]
        assert math.isclose(volatility, statistics.stdev(minute_returns), abs_tol=1e-12)
        assert latest == max(row[2] for row in candles) and ingested == max(
            row[15] for row in candles
        )
    target_dir = output / "target"
    catalog = json.loads((target_dir / "catalog.json").read_text(encoding="utf-8"))
    assert "model.marketpulse_analytics.stg_candles" in catalog["nodes"]
    assert "model.marketpulse_analytics.daily_market" in catalog["nodes"]
    assert "source.marketpulse_analytics.published.typed_candles" in catalog["sources"]
    return {
        "staged_rows": len(observed),
        "daily_rows_reconciled": len(summaries),
        "exact_row_equality": True,
        "trusted_files_unchanged": len(before),
        "dbt_catalog_model_and_source": True,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    with TemporaryDirectory(prefix="marketpulse-dbt-") as directory:
        report = demonstrate(Path(directory))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report))


if __name__ == "__main__":
    main()
