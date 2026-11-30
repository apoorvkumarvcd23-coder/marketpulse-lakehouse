"""Partition-at-a-time export and content reconciliation for candidate snapshots."""

from datetime import date
from pathlib import Path

import duckdb

SCHEMA = {
    "symbol": "VARCHAR",
    "interval": "VARCHAR",
    "open_time": "TIMESTAMP WITH TIME ZONE",
    "close_time": "TIMESTAMP WITH TIME ZONE",
    **dict.fromkeys(("open", "high", "low", "close", "volume", "quote_volume"), "DECIMAL(38,8)"),
    "trade_count": "BIGINT",
    "source_file": "VARCHAR",
    "checksum": "VARCHAR",
    "run_id": "VARCHAR",
    "ingestion_time": "TIMESTAMP WITH TIME ZONE",
    "trade_date": "DATE",
}
COLUMNS = ", ".join(SCHEMA)
MEMORY_LIMIT = "256MB"


class ParquetError(ValueError):
    """A candidate export does not exactly match the typed warehouse."""


def configure(connection, spill: Path) -> None:
    connection.execute("SET TimeZone = 'UTC'")
    connection.execute("SET memory_limit = '256MB'")
    connection.execute("SET threads = 1")
    connection.execute("SET temp_directory = ?", [str(spill)])


def export_partitioned(connection, destination: Path) -> None:
    """Fetch only one partition key at a time; SQL streams each partition to disk."""
    destination.mkdir(parents=True, exist_ok=False)
    after = None
    while True:
        where = "WHERE (symbol, trade_date) > (?, ?)" if after else ""
        row = connection.execute(
            f"SELECT symbol, trade_date FROM marketpulse_data.typed_candles {where} "
            "ORDER BY symbol, trade_date LIMIT 1",
            list(after) if after else [],
        ).fetchone()
        if row is None:
            return
        symbol, day = row
        if symbol not in {"BTCUSDT", "ETHUSDT", "SOLUSDT"} or type(day) is not date:
            raise ParquetError("invalid partition identity")
        target = destination / f"symbol={symbol}" / f"trade_date={day.isoformat()}"
        target.mkdir(parents=True)
        escaped = str(target / "part-00000.parquet").replace("'", "''")
        connection.execute(
            f"COPY (SELECT {COLUMNS} FROM marketpulse_data.typed_candles "
            f"WHERE symbol=? AND trade_date=? ORDER BY open_time) TO '{escaped}' "
            "(FORMAT PARQUET, ROW_GROUP_SIZE 2048)",
            [symbol, day],
        )
        after = row


def validate_export(database: Path, destination: Path, spill: Path) -> dict:
    """Check physical values without Hive overriding misplaced partition columns."""
    with duckdb.connect(str(database), read_only=True) as connection:
        configure(connection, spill)
        files = 0
        for path in destination.rglob("*.parquet"):
            parts = path.relative_to(destination).parts
            if (
                len(parts) != 3
                or parts[0] not in {"symbol=BTCUSDT", "symbol=ETHUSDT", "symbol=SOLUSDT"}
                or not parts[1].startswith("trade_date=")
                or parts[2] != "part-00000.parquet"
            ):
                raise ParquetError("unexpected Parquet partition path")
            try:
                day = date.fromisoformat(parts[1].removeprefix("trade_date="))
            except ValueError as exc:
                raise ParquetError("invalid Parquet partition date") from exc
            if parts[1] != "trade_date=" + day.isoformat():
                raise ParquetError("noncanonical Parquet partition date")
            schema = connection.execute(
                "DESCRIBE SELECT * FROM read_parquet(?, hive_partitioning=false)", [str(path)]
            ).fetchall()  # Fixed sixteen-column metadata, never historical data rows.
            if {r[0]: r[1] for r in schema} != SCHEMA:
                raise ParquetError("Parquet schema mismatch")
            bad = connection.execute(
                "SELECT COUNT(*) FROM read_parquet(?, hive_partitioning=false) "
                "WHERE symbol IS DISTINCT FROM ? OR trade_date IS DISTINCT FROM ? "
                "OR trade_date IS DISTINCT FROM CAST(open_time AT TIME ZONE 'UTC' AS DATE)",
                [str(path), parts[0].removeprefix("symbol="), day],
            ).fetchone()[0]
            if bad:
                raise ParquetError("Parquet partition values mismatch")
            files += 1
        if not files:
            raise ParquetError("empty Parquet export")
        glob = str(destination / "**" / "*.parquet")
        connection.execute(
            "CREATE TEMP VIEW exported AS SELECT * FROM read_parquet("
            "'" + glob.replace("'", "''") + "', hive_partitioning=false)"
        )
        count, keys, bad = connection.execute(
            "SELECT COUNT(*), COUNT(DISTINCT (symbol, interval, open_time)), "
            "COUNT(*) FILTER (WHERE symbol IS NULL OR interval IS DISTINCT FROM '1m' "
            "OR open_time IS NULL) FROM exported"
        ).fetchone()
        if count != keys or bad:
            raise ParquetError("Parquet business keys are invalid or duplicated")
        for left, right in [
            ("exported", "marketpulse_data.typed_candles"),
            ("marketpulse_data.typed_candles", "exported"),
        ]:
            mismatch = connection.execute(
                f"SELECT EXISTS (SELECT {COLUMNS} FROM {left} EXCEPT ALL "
                f"SELECT {COLUMNS} FROM {right})"
            ).fetchone()[0]
            if mismatch:
                raise ParquetError("warehouse/Parquet content mismatch")
        return {
            "rows": count,
            "distinct_keys": keys,
            "partitions": files,
            "files": files,
            "schema_columns": len(SCHEMA),
            "physical_partition_values_verified": True,
            "full_row_multiset_reconciled": True,
            "duckdb_memory_limit": MEMORY_LIMIT,
            "duckdb_threads": 1,
            "historical_rows_fetched_into_python": 0,
        }
