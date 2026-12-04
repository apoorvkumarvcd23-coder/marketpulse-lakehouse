"""Tests for the small, local dlt incremental candle pipeline."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID

import dlt
import duckdb

from marketpulse import cli
from marketpulse.contracts import MarketCandle
from marketpulse.ingestion.dlt_candles import (
    DLT_DATASET_NAME,
    DLT_PIPELINE_NAME,
    DLT_TABLE_NAME,
    incremental_candles,
    load_incremental_candles,
)

RUN_ID = UUID("f7ec9eae-7d31-4171-b039-0269c8d1c6e4")
INGESTION_TIME = datetime(2026, 9, 19, tzinfo=UTC)


def _candle(minute: int, *, close: str = "42266.95000000", symbol: str = "BTCUSDT") -> MarketCandle:
    open_time = datetime(2024, 1, 1, tzinfo=UTC) + timedelta(minutes=minute)
    return MarketCandle.model_validate(
        {
            "symbol": symbol,
            "interval": "1m",
            "open_time": open_time,
            "open": "42283.58000000",
            "high": "42288.00000000",
            "low": "42261.02000000",
            "close": close,
            "volume": "13.70612000",
            "close_time": open_time + timedelta(seconds=59, milliseconds=999),
            "quote_volume": "579426.35515540",
            "trade_count": 624,
            "source_file": "BTCUSDT-1m-2024-01-01.csv",
            "checksum": "a" * 64,
            "ingestion_time": INGESTION_TIME,
            "run_id": RUN_ID,
        }
    )


def _stored_rows(destination: Path) -> list[tuple[str, str, str]]:
    connection = duckdb.connect(str(destination), read_only=True)
    try:
        return connection.execute(
            f"""
            SELECT symbol, CAST(open_time AS VARCHAR), close
            FROM {DLT_DATASET_NAME}.{DLT_TABLE_NAME}
            ORDER BY open_time, symbol, interval
            """
        ).fetchall()
    finally:
        connection.close()


def test_first_dlt_run_creates_a_local_merged_candle_table(tmp_path: Path) -> None:
    destination = tmp_path / "marketpulse.duckdb"

    result = load_incremental_candles([_candle(0), _candle(1)], destination_path=destination)

    assert result.destination_path == destination
    assert result.submitted_rows == 2
    assert len(result.load_ids) == 1
    assert [(symbol, close) for symbol, _open_time, close in _stored_rows(destination)] == [
        ("BTCUSDT", "42266.95000000"),
        ("BTCUSDT", "42266.95000000"),
    ]


def test_incremental_rerun_keeps_old_keys_and_loads_only_the_newer_candle(
    tmp_path: Path,
) -> None:
    destination = tmp_path / "marketpulse.duckdb"
    load_incremental_candles([_candle(0), _candle(1)], destination_path=destination)

    result = load_incremental_candles(
        [
            _candle(0, close="42267.00000000"),
            _candle(1),
            _candle(2, close="42270.00000000"),
        ],
        destination_path=destination,
    )
    rows = _stored_rows(destination)

    assert result.submitted_rows == 3
    assert len(rows) == 3
    assert [row[2] for row in rows] == [
        "42266.95000000",
        "42266.95000000",
        "42270.00000000",
    ]


def test_empty_incremental_run_is_safe_after_the_cursor_is_saved(tmp_path: Path) -> None:
    destination = tmp_path / "marketpulse.duckdb"
    load_incremental_candles([_candle(0)], destination_path=destination)

    result = load_incremental_candles([], destination_path=destination)

    assert result.submitted_rows == 0
    assert _stored_rows(destination)[0][0] == "BTCUSDT"


def test_cli_load_sample_connects_trusted_candles_to_dlt(
    tmp_path: Path, monkeypatch: object, capsys: object
) -> None:
    destination = tmp_path / "marketpulse.duckdb"
    observed: dict[str, object] = {}

    def fake_fetch(output_directory: Path, *, limit: int) -> object:
        observed["source"] = output_directory
        observed["limit"] = limit
        return type("Batch", (), {"candles": (_candle(0),)})()

    def fake_load(candles: object, *, destination_path: Path) -> object:
        observed["candles"] = candles
        observed["destination"] = destination_path
        return type(
            "Result",
            (),
            {
                "submitted_rows": 1,
                "destination_path": destination_path,
                "load_ids": ("test-load",),
            },
        )()

    def fake_summary(**kwargs: object) -> object:
        assert kwargs["destination_path"] == destination
        return type("Summary", (), {"candle_count": 1})()

    monkeypatch.setattr(cli, "fetch_sample", fake_fetch)
    monkeypatch.setattr(cli, "load_incremental_candles", fake_load)
    monkeypatch.setattr(cli, "summarize_candles", fake_summary)

    assert (
        cli.main(
            ["load-sample", "--output-dir", "data/raw-test", "--destination", str(destination)]
        )
        == 0
    )
    assert observed["source"] == Path("data/raw-test")
    assert observed["destination"] == destination
    output = capsys.readouterr().out
    assert "Loaded: 1 trusted candle(s)" in output
    assert "Stored BTCUSDT 1m candles: 1" in output


def test_cli_full_sample_rerun_keeps_one_row_per_candle_key(
    tmp_path: Path, monkeypatch: object, capsys: object
) -> None:
    """Prove the complete command path is idempotent without downloading public bytes."""
    destination = tmp_path / "marketpulse.duckdb"
    candles = tuple(_candle(minute) for minute in range(5))

    def fake_fetch(output_directory: Path, *, limit: int) -> object:
        assert output_directory == Path("data/raw-test")
        assert limit == 5
        return type("Batch", (), {"candles": candles})()

    monkeypatch.setattr(cli, "fetch_sample", fake_fetch)
    arguments = [
        "load-sample",
        "--output-dir",
        "data/raw-test",
        "--destination",
        str(destination),
        "--limit",
        "5",
    ]

    assert cli.main(arguments) == 0
    assert cli.main(arguments) == 0
    output = capsys.readouterr().out
    assert output.count("Loaded: 5 trusted candle(s)") == 2
    assert "Stored BTCUSDT 1m candles: 5" in output
    connection = duckdb.connect(str(destination), read_only=True)
    try:
        row_count, distinct_keys = connection.execute(
            f"""
            SELECT COUNT(*), COUNT(DISTINCT (symbol, interval, open_time))
            FROM {DLT_DATASET_NAME}.{DLT_TABLE_NAME}
            """
        ).fetchone()
    finally:
        connection.close()
    assert (row_count, distinct_keys) == (5, 5)


def test_later_btc_cursor_does_not_skip_earlier_eth_or_same_time_sol(tmp_path):
    destination = tmp_path / "isolated.duckdb"
    load_incremental_candles([_candle(1440), _candle(1441)], destination_path=destination)
    load_incremental_candles(
        [_candle(0, symbol="ETHUSDT"), _candle(1, symbol="ETHUSDT")],
        destination_path=destination,
    )
    load_incremental_candles([_candle(1441, symbol="SOLUSDT")], destination_path=destination)
    rows = _stored_rows(destination)
    assert sorted(row[0] for row in rows) == ["BTCUSDT"] * 2 + ["ETHUSDT"] * 2 + ["SOLUSDT"]


def test_incremental_state_does_not_cross_sibling_database_destinations(tmp_path):
    first, second = tmp_path / "first.duckdb", tmp_path / "second.duckdb"
    load_incremental_candles([_candle(1440)], destination_path=first)
    load_incremental_candles([_candle(0)], destination_path=second)
    assert len(_stored_rows(first)) == len(_stored_rows(second)) == 1


def test_mixed_unsorted_partition_overlap_replays_without_duplicate_keys(tmp_path):
    destination = tmp_path / "mixed.duckdb"
    first = [
        _candle(1441),
        _candle(2, symbol="ETHUSDT"),
        _candle(0, symbol="ETHUSDT"),
        _candle(1, symbol="SOLUSDT"),
        _candle(1440),
    ]
    load_incremental_candles(first, destination_path=destination)
    overlap = [
        _candle(2, symbol="ETHUSDT"),
        _candle(3, symbol="ETHUSDT"),
        _candle(1, symbol="SOLUSDT"),
        _candle(2, symbol="SOLUSDT"),
        _candle(1441),
        _candle(1442),
    ]
    load_incremental_candles(overlap, destination_path=destination)
    before = _stored_rows(destination)
    load_incremental_candles(list(reversed(overlap)), destination_path=destination)
    assert _stored_rows(destination) == before
    assert len(before) == 8
    assert sorted(row[0] for row in before) == ["BTCUSDT"] * 3 + ["ETHUSDT"] * 3 + ["SOLUSDT"] * 2


def test_legacy_global_cursor_is_not_reused_as_a_partition_cursor(tmp_path):
    destination = tmp_path / "legacy.duckdb"
    legacy = dlt.pipeline(
        pipeline_name=DLT_PIPELINE_NAME,
        pipelines_dir=str(tmp_path / ".dlt"),
        destination=dlt.destinations.duckdb(str(destination)),
        dataset_name=DLT_DATASET_NAME,
    )
    legacy.run(incremental_candles([_candle(1440)]))
    load_incremental_candles(
        [_candle(0, symbol="ETHUSDT"), _candle(0), _candle(1440)],
        destination_path=destination,
    )
    rows = _stored_rows(destination)
    assert len(rows) == 3
    load_incremental_candles([_candle(1)], destination_path=destination)
    assert _stored_rows(destination) == rows  # older BTC now needs explicit bounded mode


def test_empty_initial_load_is_a_noop_without_database_or_state_creation(tmp_path):
    destination = tmp_path / "empty.duckdb"
    result = load_incremental_candles([], destination_path=destination)
    assert result.submitted_rows == 0 and result.load_ids == ()
    assert not destination.exists() and not (tmp_path / ".dlt").exists()
