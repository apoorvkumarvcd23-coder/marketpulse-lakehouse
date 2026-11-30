"""Real DuckDB/Parquet checks; synthetic SQL history is not exchange ingestion."""

import shutil
from datetime import date

import duckdb
import pytest

from marketpulse import batch
from marketpulse.parquet import SCHEMA, ParquetError, configure, export_partitioned, validate_export


def history(database, days=2):
    with duckdb.connect(str(database)) as db:
        db.execute("CREATE SCHEMA marketpulse_data")
        db.execute(
            "CREATE TABLE marketpulse_data.typed_candles ("
            + ",".join(name + " " + kind for name, kind in SCHEMA.items())
            + ")"
        )
        db.execute(
            """
            INSERT INTO marketpulse_data.typed_candles
            SELECT symbol, '1m', ts, ts + INTERVAL '59.999999 seconds',
                   100.00000001,103,99,102,2.5,250,10,
                   'synthetic://partition-history','synthetic-checksum',
                   'synthetic-run',TIMESTAMPTZ '2026-01-01 00:00:00+00',
                   CAST(ts AT TIME ZONE 'UTC' AS DATE)
            FROM unnest(['BTCUSDT','ETHUSDT','SOLUSDT']) s(symbol),
                 generate_series(TIMESTAMPTZ '2025-01-01 00:00:00+00',
                    TIMESTAMPTZ '2025-01-01 00:00:00+00' + ? * INTERVAL '1 day'
                    - INTERVAL '1 minute',INTERVAL '1 minute') t(ts)
        """,
            [days],
        )


def rewrite(path, select):
    target = path.with_suffix(".replacement")
    with duckdb.connect() as db:
        escaped = str(target).replace("'", "''")
        db.execute(f"COPY ({select}) TO '{escaped}' (FORMAT PARQUET)", [str(path)])
    target.replace(path)


@pytest.fixture
def candidate(tmp_path):
    database = tmp_path / "history.duckdb"
    history(database)
    parquet = tmp_path / "parquet"
    with duckdb.connect(str(database)) as db:
        configure(db, tmp_path / "spill-export")
        export_partitioned(db, parquet)
    return database, parquet, tmp_path / "spill-validate"


def test_physical_schema_precision_utc_and_partition_reconciliation(candidate):
    database, parquet, spill = candidate
    audit = validate_export(database, parquet, spill)
    assert audit["rows"] == audit["distinct_keys"] == 8640
    assert audit["files"] == audit["partitions"] == 6
    assert audit["schema_columns"] == 16 and audit["full_row_multiset_reconciled"]
    with duckdb.connect() as db:
        row = db.execute(
            "SELECT open, close_time FROM read_parquet(?,hive_partitioning=true) LIMIT 1",
            [str(parquet / "**/*.parquet")],
        ).fetchone()
    assert str(row[0]) == "100.00000001" and row[1].microsecond == 999999


@pytest.mark.parametrize(
    "fault", ["value", "key", "schema", "partition", "missing", "duplicate", "extra"]
)
def test_same_count_content_schema_and_partition_faults_are_rejected(candidate, fault):
    database, parquet, spill = candidate
    path = next(parquet.rglob("*.parquet"))
    base = "SELECT * FROM read_parquet(?,hive_partitioning=false)"
    if fault == "value":
        rewrite(path, base.replace("SELECT *", "SELECT * REPLACE (close+1 AS close)"))
    elif fault == "key":
        rewrite(path, base.replace("SELECT *", "SELECT * REPLACE ('5m' AS interval)"))
    elif fault == "schema":
        rewrite(path, base.replace("SELECT *", "SELECT * REPLACE (CAST(open AS DOUBLE) AS open)"))
    elif fault == "partition":
        target = path.parent.with_name("trade_date=2025-02-01")
        path.parent.rename(target)
    elif fault == "missing":
        path.unlink()
    elif fault == "duplicate":
        rewrite(
            path, base.replace("SELECT *", "SELECT * REPLACE (MIN(open_time) OVER () AS open_time)")
        )
    elif fault == "extra":
        shutil.copyfile(path, path.with_name("extra.parquet"))
    with pytest.raises(ParquetError):
        validate_export(database, parquet, spill)


def test_same_count_corruption_never_replaces_trusted_snapshot(tmp_path, monkeypatch):
    fixtures, root = tmp_path / "fixtures", tmp_path / "batch"
    batch.create_fixture(fixtures)
    batch.run_batch(date(2024, 1, 1), root=root, fixture_dir=fixtures, symbols=["BTCUSDT"])
    previous = batch.current_snapshot(root)
    before = {
        str(p.relative_to(previous)): p.read_bytes() for p in previous.rglob("*") if p.is_file()
    }
    pointer = (root / "current.json").read_bytes()
    real = batch.build_analytics

    def corrupt(database, parquet):
        real(database, parquet)
        rewrite(
            next(parquet.rglob("*.parquet")),
            "SELECT * REPLACE (close+1 AS close) FROM read_parquet(?,hive_partitioning=false)",
        )

    monkeypatch.setattr(batch, "build_analytics", corrupt)
    with pytest.raises(ParquetError, match="content mismatch"):
        batch.run_batch(date(2024, 1, 1), root=root, fixture_dir=fixtures, symbols=["BTCUSDT"])
    assert (root / "current.json").read_bytes() == pointer
    assert before == {
        str(p.relative_to(previous)): p.read_bytes() for p in previous.rglob("*") if p.is_file()
    }
    assert len(list((root / "runs").glob("*/rejected.json"))) == 1


def test_export_fetches_partition_keys_and_fixed_metadata_only_for_31_days(tmp_path):
    database = tmp_path / "history.duckdb"
    history(database, 31)

    class BoundedCursor:
        def __init__(self, inner):
            self.inner = inner

        def execute(self, sql, params):
            assert "SELECT symbol, trade_date" in sql or sql.startswith("COPY")
            self.result = self.inner.execute(sql, params)
            return self

        def fetchone(self):
            row = self.result.fetchone()
            assert row is None or len(row) == 2
            return row

        def fetchall(self):
            raise AssertionError("Historical rows fetched into Python")

    with duckdb.connect(str(database)) as db:
        configure(db, tmp_path / "spill-export")
        export_partitioned(BoundedCursor(db), tmp_path / "parquet")
    audit = validate_export(database, tmp_path / "parquet", tmp_path / "spill-validate")
    assert audit["rows"] == audit["distinct_keys"] == 31 * 3 * 1440
    assert audit["files"] == audit["partitions"] == 93
    assert audit["duckdb_memory_limit"] == "256MB" and audit["duckdb_threads"] == 1


def test_unsupported_symbol_cannot_become_a_partition_path(tmp_path):
    database = tmp_path / "history.duckdb"
    history(database, 1)
    with duckdb.connect(str(database)) as db:
        db.execute("UPDATE marketpulse_data.typed_candles SET symbol='../unsafe'")
        with pytest.raises(ParquetError, match="partition identity"):
            export_partitioned(db, tmp_path / "parquet")
