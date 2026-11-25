"""Verified row diagnostics preserve source identity and never publish partial data."""

import csv
import hashlib
import io
import json
from datetime import UTC, date, datetime, timedelta
from zipfile import ZIP_DEFLATED, ZipFile

import pytest

from marketpulse import batch
from marketpulse.ingestion.checksum import ChecksumError, sha256_file

RUN_ID = "a" * 32


def candle_row(day, unit=None, minute=0):
    source = batch.Source("BTCUSDT", day)
    multiplier = 1000 if (unit or source.unit) == "ms" else 1_000_000
    seconds = int(datetime.combine(day, datetime.min.time(), UTC).timestamp()) + minute * 60
    start = seconds * multiplier
    return [
        str(start),
        "100.00000001",
        "103",
        "99",
        "101",
        "2.5",
        str(start + 60 * multiplier - 1),
        "250",
        "10",
        "1",
        "100",
        "0",
    ]


def archive(directory, day, rows=None, content=None):
    source = batch.Source("BTCUSDT", day)
    directory.mkdir(parents=True, exist_ok=True)
    if content is None:
        text = io.StringIO(newline="")
        csv.writer(text, lineterminator="\n").writerows(rows)
        content = text.getvalue().encode()
    path = directory / source.name
    with ZipFile(path, "w", compression=ZIP_DEFLATED) as zipped:
        zipped.writestr(source.name[:-4] + ".csv", content)
    path.with_name(path.name + ".CHECKSUM").write_text(f"{sha256_file(path)}  {path.name}\n")
    return path, source


@pytest.mark.parametrize("day", [date(2024, 12, 31), date(2025, 1, 1)])
@pytest.mark.parametrize("minute", [0, 1439])
def test_format_change_first_and_last_minutes_keep_exact_utc_and_close_precision(
    tmp_path, day, minute
):
    path, source = archive(tmp_path, day, [candle_row(day, minute=minute)])
    candles, duplicates = batch.read_archive(path, source, RUN_ID)
    assert duplicates == 0
    candle = candles[0]
    expected = datetime.combine(day, datetime.min.time(), UTC) + timedelta(minutes=minute)
    assert candle.open_time == expected
    quantum = timedelta(milliseconds=1) if source.unit == "ms" else timedelta(microseconds=1)
    assert candle.close_time == expected + timedelta(minutes=1) - quantum
    assert candle.checksum == sha256_file(path) and candle.source_file == source.url


@pytest.mark.parametrize(
    "day,wrong_unit",
    [
        (date(2024, 12, 31), "us"),
        (date(2025, 1, 1), "ms"),
    ],
)
def test_source_format_is_not_guessed_from_timestamp_magnitude(tmp_path, day, wrong_unit):
    path, source = archive(tmp_path, day, [candle_row(day, unit=wrong_unit)])
    with pytest.raises(batch.RowRejectionError) as error:
        batch.read_archive(path, source, RUN_ID)
    audit = error.value.audit
    assert audit["source"]["timestamp_unit"] == source.unit
    assert audit["rejections"][0]["reason"] == "invalid_timestamp"
    assert audit["counts"]["rejected_rows"] == 1 and audit["counts"]["published_rows"] == 0


@pytest.mark.parametrize(
    "fault,reason",
    [
        ("columns", "column_count"),
        ("timestamp", "invalid_timestamp"),
        ("date", "invalid_interval"),
        ("alignment", "invalid_interval"),
        ("close", "invalid_interval"),
        ("ohlc", "invalid_typed_candle"),
        ("negative", "invalid_typed_candle"),
        ("precision", "decimal_precision"),
        ("magnitude", "decimal_magnitude"),
    ],
)
def test_fixed_row_reason_categories_do_not_echo_untrusted_values(tmp_path, fault, reason):
    day = date(2025, 1, 1)
    row = candle_row(day)
    if fault == "columns":
        row.pop()
    elif fault == "timestamp":
        row[0] = "synthetic-private-marker"
    elif fault == "date":
        row = candle_row(day + timedelta(days=1))
    elif fault == "alignment":
        row[0] = str(int(row[0]) + 1)
    elif fault == "close":
        row[6] = str(int(row[0]) + 60_000_000)
    elif fault == "ohlc":
        row[2] = "1"
    elif fault == "negative":
        row[5] = "-1"
    elif fault == "precision":
        row[1] = "100.000000001"
    else:
        row[1:5] = ["1000000000000000000000000000000"] * 4
    path, source = archive(tmp_path, day, [row])
    with pytest.raises(batch.RowRejectionError) as error:
        batch.read_archive(path, source, RUN_ID)
    audit = error.value.audit
    assert audit["rejections"] == [
        {
            "row": 1,
            "reason": reason,
            "fields_sha256": hashlib.sha256(
                json.dumps(row, ensure_ascii=False, separators=(",", ":")).encode()
            ).hexdigest(),
        }
    ]
    assert "synthetic-private-marker" not in json.dumps(audit)


@pytest.mark.parametrize("day", [date(2024, 12, 31), date(2025, 1, 1)])
def test_complete_mixed_archive_counts_all_rejections_and_normalized_duplicates(tmp_path, day):
    good = candle_row(day)
    conflict = [*good]
    conflict[4] = "102"
    precision = candle_row(day, minute=1)
    precision[1] = "100.000000001"
    short = candle_row(day, minute=2)[:-1]
    typed = candle_row(day, minute=3)
    typed[8] = "synthetic-private-marker"
    path, source = archive(tmp_path, day, [good, good, conflict, precision, short, typed])
    before = {p.name: p.read_bytes() for p in tmp_path.iterdir()}
    with pytest.raises(batch.RowRejectionError) as error:
        batch.read_archive(path, source, RUN_ID)
    audit = error.value.audit
    assert audit["counts"] == {
        "input_rows": 6,
        "valid_unique_rows": 1,
        "duplicate_rows": 1,
        "rejected_rows": 4,
        "published_rows": 0,
    }
    assert [r["row"] for r in audit["rejections"]] == [3, 4, 5, 6]
    assert [r["reason"] for r in audit["rejections"]] == [
        "conflicting_duplicate",
        "decimal_precision",
        "column_count",
        "invalid_typed_candle",
    ]
    assert audit["source"] == {
        "symbol": "BTCUSDT",
        "day": str(day),
        "url": source.url,
        "archive": source.name,
        "member": source.name[:-4] + ".csv",
        "timestamp_unit": source.unit,
        "sha256": sha256_file(path),
    }
    assert {p.name: p.read_bytes() for p in tmp_path.iterdir()} == before


@pytest.mark.parametrize("content", [b'"unclosed\n', b"\xff\n"])
def test_incomplete_csv_or_decode_failure_never_claims_complete_row_counts(tmp_path, content):
    path, source = archive(tmp_path, date(2025, 1, 1), content=content)
    with pytest.raises(batch.BatchError) as error:
        batch.read_archive(path, source, RUN_ID)
    assert not isinstance(error.value, batch.RowRejectionError)


def test_normalized_duplicates_and_multiline_fields_use_csv_record_numbers(tmp_path):
    day = date(2025, 1, 1)
    good = candle_row(day)
    same_value = [*good]
    same_value[1] = "100.0000000100"
    bad = candle_row(day, minute=1)
    bad[8] = "synthetic\ninvalid\ntrade-count"
    path, source = archive(tmp_path, day, [good, same_value, bad])
    with pytest.raises(batch.RowRejectionError) as error:
        batch.read_archive(path, source, RUN_ID)
    audit = error.value.audit
    assert audit["counts"] == {
        "input_rows": 3,
        "valid_unique_rows": 1,
        "duplicate_rows": 1,
        "rejected_rows": 1,
        "published_rows": 0,
    }
    assert audit["rejections"][0]["row"] == 3
    assert audit["rejections"][0]["reason"] == "invalid_typed_candle"
    assert "trade-count" not in json.dumps(audit)


def test_row_limit_aborts_instead_of_publishing_truncated_diagnostics(tmp_path):
    day = date(2025, 1, 1)
    path, source = archive(tmp_path, day, [candle_row(day)] * (batch.MAX_ROWS + 1))
    with pytest.raises(batch.BatchError, match="row budget") as error:
        batch.read_archive(path, source, RUN_ID)
    assert not isinstance(error.value, batch.RowRejectionError)


def trusted(root):
    snapshot = batch.current_snapshot(root)
    return {
        "pointer": (root / "current.json").read_bytes(),
        **{
            str(path.relative_to(snapshot)): path.read_bytes()
            for path in snapshot.rglob("*")
            if path.is_file()
        },
    }


@pytest.mark.parametrize("day", [date(2024, 12, 31), date(2025, 1, 1)])
def test_persisted_quarantine_keeps_every_trusted_byte_and_does_not_load_candidates(
    tmp_path, monkeypatch, day
):
    fixtures, root = tmp_path / "fixture", tmp_path / "batch"
    batch.create_fixture(fixtures, day)
    batch.run_batch(day, root=root, fixture_dir=fixtures)
    before = trusted(root)
    good = candle_row(day)
    bad = candle_row(day, minute=1)
    bad[2] = "1"
    path, source = archive(fixtures, day, [good, bad, bad])

    def forbidden(*args, **kwargs):
        raise AssertionError("Rejected candidates reached the database loader")

    monkeypatch.setattr(batch, "load_bounded_candles", forbidden)
    with pytest.raises(batch.RowRejectionError):
        batch.run_batch(day, root=root, fixture_dir=fixtures)
    rejected_path = next((root / "runs").glob("*/rejected.json"))
    rejected = json.loads(rejected_path.read_text())
    audit = json.loads((rejected_path.parent / rejected["quarantine_file"]).read_text())
    assert audit["counts"] == {
        "input_rows": 3,
        "valid_unique_rows": 1,
        "duplicate_rows": 0,
        "rejected_rows": 2,
        "published_rows": 0,
    }
    assert rejected["rejected"] == 2 and rejected["sources"][0]["checksum_status"] == "verified"
    assert audit["source"]["sha256"] == sha256_file(path)
    assert (
        rejected_path.parent / "raw/source=binance/symbol=BTCUSDT" / f"date={day}" / source.name
    ).read_bytes() == path.read_bytes()
    assert not (rejected_path.parent / "warehouse.duckdb").exists()
    assert trusted(root) == before


def test_checksum_rejection_records_source_but_never_parses_rows(tmp_path, monkeypatch):
    day = date(2025, 1, 1)
    fixtures, root = tmp_path / "fixture", tmp_path / "batch"
    batch.create_fixture(fixtures, day)
    source = batch.plan(day)[0]
    (fixtures / source.name).write_bytes(b"synthetic-unverified-marker")

    def forbidden(*args, **kwargs):
        raise AssertionError("Checksum-invalid bytes reached CSV parsing")

    monkeypatch.setattr(batch.csv, "reader", forbidden)
    with pytest.raises(ChecksumError):
        batch.run_batch(day, root=root, fixture_dir=fixtures)
    rejected_path = next((root / "runs").glob("*/rejected.json"))
    rejected = json.loads(rejected_path.read_text())
    report = rejected["sources"][0]
    assert report["url"] == source.url and report["timestamp_unit"] == "us"
    assert report["checksum_status"] == "rejected" and report["validation"] == "not_started"
    assert report["row_counts"] is None
    assert not (rejected_path.parent / "quarantine.json").exists()
    assert not (root / "current.json").exists()
