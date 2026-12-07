"""Compare warm symbol/day queries on identical synthetic CSV and Parquet rows."""

import argparse
import hashlib
import json
import platform
import statistics
import subprocess
import time
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

SYMBOLS = ("BTCUSDT", "ETHUSDT", "SOLUSDT")
DAYS = (1, 8, 15, 22, 31)
ROUNDS = 12


def benchmark(root: Path) -> dict:
    csv = root / "candles.csv"
    parquet = root / "parquet"
    with duckdb.connect() as db:
        db.execute("SET threads=1")
        db.execute("""
            CREATE TABLE candles AS
            SELECT symbol, CAST(ts AS DATE) AS day, ts,
                   CAST(10000 + i % 919 AS DECIMAL(24,8)) / 100 AS price,
                   CAST(1 + i % 97 AS BIGINT) AS volume
            FROM unnest(['BTCUSDT','ETHUSDT','SOLUSDT']) s(symbol),
                 generate_series(TIMESTAMP '2025-01-01 00:00:00',
                     TIMESTAMP '2025-01-31 23:59:00', INTERVAL '1 minute')
                     WITH ORDINALITY AS t(ts, i)
        """)
        # Keep values exact across serializations so equality is a strict oracle.
        db.execute("ALTER TABLE candles ALTER price TYPE DECIMAL(24,8)")
        db.execute("COPY candles TO ? (FORMAT CSV, HEADER)", [str(csv)])
        db.execute("COPY candles TO ? (FORMAT PARQUET, PARTITION_BY (symbol, day))", [str(parquet)])
        csv_source = (
            "read_csv(?, auto_detect=false, header=true, columns={"
            "'symbol':'VARCHAR','day':'DATE','ts':'TIMESTAMP',"
            "'price':'DECIMAL(24,8)','volume':'BIGINT'})"
        )
        pq_source = "read_parquet(?, hive_partitioning=true)"
        paths = {"csv": str(csv), "parquet": (parquet / "*/*/*.parquet").as_posix()}
        columns = "symbol, day, ts, price, volume"
        sources = {"csv": csv_source, "parquet": pq_source}
        for source in sources:
            scan = f"SELECT {columns} FROM {sources[source]}"
            original = f"SELECT {columns} FROM candles"
            mismatch = db.execute(
                f"({scan} EXCEPT ALL {original}) UNION ALL ({original} EXCEPT ALL {scan}) LIMIT 1",
                [paths[source], paths[source]],
            ).fetchone()
            if mismatch is not None:
                raise RuntimeError(f"{source} rows differ from the original")

        queries = [(symbol, f"2025-01-{day:02d}") for symbol in SYMBOLS for day in DAYS]
        tail = " WHERE symbol=? AND day=CAST(? AS DATE) GROUP BY date_trunc('hour',ts) ORDER BY 1"
        prefix = "SELECT date_trunc('hour',ts), min(price), max(price), sum(volume), count(*) FROM "
        expected = {
            (symbol, day): db.execute(prefix + "candles" + tail, [symbol, day]).fetchall()
            for symbol, day in queries
        }
        records = []
        for round_number in range(ROUNDS + 1):
            for index, (symbol, day) in enumerate(queries):
                order = (
                    ("csv", "parquet") if (round_number + index) % 2 == 0 else ("parquet", "csv")
                )
                record = {"round": round_number, "symbol": symbol, "day": day, "order": order}
                for source in order:
                    started = time.perf_counter_ns()
                    rows = db.execute(
                        prefix + sources[source] + tail, [paths[source], symbol, day]
                    ).fetchall()
                    record[f"{source}_ms"] = (time.perf_counter_ns() - started) / 1e6
                    if rows != expected[(symbol, day)] or len(rows) != 24:
                        raise RuntimeError(f"{source} query mismatch for {symbol} {day}")
                if round_number:
                    records.append(record)
        data_rows = db.execute("SELECT count(*) FROM candles").fetchone()[0]

    files = sorted(parquet.rglob("*.parquet"))
    csv_median = statistics.median(row["csv_ms"] for row in records)
    parquet_median = statistics.median(row["parquet_ms"] for row in records)
    return {
        "source_commit": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
        "platform": platform.platform(),
        "python": platform.python_version(),
        "duckdb": duckdb.__version__,
        "threads": 1,
        "synthetic_rows": data_rows,
        "csv_sha256": hashlib.sha256(csv.read_bytes()).hexdigest(),
        "csv_bytes": csv.stat().st_size,
        "parquet_partitions": len(files),
        "parquet_bytes": sum(path.stat().st_size for path in files),
        "full_row_equality": True,
        "pairs": len(records),
        "query_results_equal": True,
        "csv_median_ms": csv_median,
        "parquet_median_ms": parquet_median,
        "median_latency_reduction_pct": 100 * (1 - parquet_median / csv_median),
        "observations": records,
        "scope": "Warm local DuckDB scans of one CSV versus Hive-partitioned Parquet. "
        "Excludes ingest, format conversion, cold OS cache and dashboard/network time.",
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    with TemporaryDirectory(prefix="marketpulse-query-benchmark-") as directory:
        result = benchmark(Path(directory))
    args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(
        json.dumps({key: value for key, value in result.items() if key != "observations"}, indent=2)
    )


if __name__ == "__main__":
    main()
