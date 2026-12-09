"""Compare the production chart query with three warm local scan routes."""

import argparse
import json
import platform
import statistics
import time
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

from marketpulse.analysis.snapshot_chart import CHART_SQL, chart_partition, query_chart
from marketpulse.contracts import MarketSymbol


def benchmark(root):
    partitions = root / "partitions"
    flat = root / "sorted.parquet"
    samples = []
    with duckdb.connect(str(root / "warehouse.duckdb")) as db:
        db.execute("SET TimeZone='UTC'")
        db.execute("SET threads=1")
        db.execute("""
            CREATE TABLE candles AS
            SELECT symbol, CAST(ts AS DATE) AS trade_date, ts AS open_time,
                   CAST((10000 + i % 919) / 100 AS DECIMAL(38,8)) AS close,
                   CAST(1 + i % 97 AS DECIMAL(38,8)) AS volume
            FROM unnest(['BTCUSDT','ETHUSDT','SOLUSDT']) s(symbol),
                 generate_series(TIMESTAMPTZ '2025-01-01 00:00:00+00',
                     TIMESTAMPTZ '2025-03-31 23:59:00+00', INTERVAL '1 minute')
                     WITH ORDINALITY AS t(ts, i)
        """)
        sorted_query = "SELECT * FROM candles ORDER BY symbol, trade_date, open_time"
        db.execute(
            "COPY (" + sorted_query + ") TO ? (FORMAT PARQUET, ROW_GROUP_SIZE 2048)", [str(flat)]
        )
        db.execute(
            "COPY (" + sorted_query + ") TO ? "
            "(FORMAT PARQUET, PARTITION_BY(symbol, trade_date), WRITE_PARTITION_COLUMNS true, "
            "FILENAME_PATTERN 'part')",
            [str(partitions)],
        )
        # Normalize DuckDB COPY filenames to the actual dashboard layout.
        files = sorted(partitions.glob("*/*/*.parquet"))
        for file in files:
            file.rename(file.with_name("part-00000.parquet"))
        assert len(files) == 270
        row_count = db.execute("SELECT count(*) FROM candles").fetchone()[0]
        routes = {
            "warehouse": ("candles", ()),
            "sorted_parquet": ("read_parquet(?)", (str(flat),)),
            "hive_glob": (
                "read_parquet(?, hive_partitioning=true)",
                ((partitions / "*/*/*.parquet").as_posix(),),
            ),
            "direct": (None, ()),
        }
        for round_number in range(13):
            for index, (symbol, day, start, end) in enumerate(
                (s, date(2025, month, day), start, end)
                for s in MarketSymbol
                for month, day, start, end in [(1, 3, 0, 24), (2, 14, 6, 12), (3, 27, 15, 24)]
            ):
                args = (symbol.value, day, start, end)
                expected = db.execute(CHART_SQL.format(source="candles"), args).fetchall()
                names = list(routes)
                offset = (round_number + index) % len(names)
                order = names[offset:] + names[:offset]
                record = {"round": round_number, "case": index, "order": order}
                path = str(chart_partition(partitions, symbol, day))
                for name in order:
                    source, params = routes[name]
                    t0 = time.perf_counter_ns()
                    if name == "direct":
                        rows = query_chart(db, path, *args)
                    else:
                        rows = db.execute(
                            CHART_SQL.format(source=source), params + args
                        ).to_arrow_table()
                    record[name] = (time.perf_counter_ns() - t0) / 1e6
                    actual = list(
                        zip(*(column.to_pylist() for column in rows.columns), strict=True)
                    )
                    if actual != expected or len(actual) != (end - start) * 60:
                        raise RuntimeError(f"{name} result differs for case {index}")
                if round_number:
                    samples.append(record)
    summary = {}
    for name in routes:
        observed = sorted(row[name] for row in samples)
        summary[name] = {
            "median_ms": statistics.median(observed),
            "p95_ms": observed[(95 * len(observed) + 99) // 100 - 1],
        }
    return {
        "platform": platform.platform(),
        "duckdb": duckdb.__version__,
        "threads": 1,
        "rows": row_count,
        "partitions": len(files),
        "paired_cases": len(samples),
        "summary": summary,
        "samples_ms": samples,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    options = parser.parse_args()
    with TemporaryDirectory(prefix="marketpulse-chart-") as directory:
        results = benchmark(Path(directory))
    options.output.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(results["summary"], indent=2))
