"""Small local dlt pipeline for incrementally loading trusted candle records."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

import dlt

from marketpulse.contracts import MarketCandle

DEFAULT_DLT_DESTINATION = Path("data/dlt/marketpulse.duckdb")
DLT_PIPELINE_NAME = "marketpulse_local_candles"
DLT_DATASET_NAME = "marketpulse_data"
DLT_TABLE_NAME = "market_candles"


@dlt.resource(
    name=DLT_TABLE_NAME,
    primary_key=["symbol", "interval", "open_time"],
    write_disposition="merge",
    incremental=dlt.sources.incremental("open_time"),
)
def incremental_candles(candles: Iterable[MarketCandle]) -> Iterable[dict[str, object]]:
    """Yield trusted candles for dlt's cursor-aware incremental extraction."""
    for candle in candles:
        yield candle.model_dump(mode="json")


@dataclass(frozen=True, slots=True)
class DltCandleLoad:
    """Evidence from one local dlt load attempt."""

    destination_path: Path
    submitted_rows: int
    load_ids: tuple[str, ...]


def load_incremental_candles(
    candles: Iterable[MarketCandle],
    *,
    destination_path: Path = DEFAULT_DLT_DESTINATION,
) -> DltCandleLoad:
    """Merge new candle business keys into a local DuckDB destination.

    Each symbol/interval resource has its own persistent open_time cursor.
    Older rows in that partition remain excluded; use load_bounded_candles for
    explicit backfills/corrections. All resources merge into the same table.
    """
    prepared_candles = tuple(candles)
    destination_path = Path(destination_path)
    if not prepared_candles:
        return DltCandleLoad(destination_path, 0, ())
    pipeline = dlt.pipeline(
        pipeline_name=DLT_PIPELINE_NAME,
        pipelines_dir=str(destination_path.parent / ".dlt"),
        destination=dlt.destinations.duckdb(str(destination_path)),
        dataset_name=DLT_DATASET_NAME,
    )
    partitions: dict[tuple[str, str], list[MarketCandle]] = {}
    for candle in prepared_candles:
        key = (candle.symbol.value, candle.interval.value)
        partitions.setdefault(key, []).append(candle)
    resources = []
    for (symbol, interval), rows in sorted(partitions.items()):
        resource = incremental_candles(rows).with_name(
            f"{DLT_TABLE_NAME}_{symbol.lower()}_{interval}"
        )
        # The decorated hint is mutable: each simultaneously bound resource
        # needs a fresh Incremental instance as well as a separate state key.
        resource.apply_hints(
            table_name=DLT_TABLE_NAME,
            incremental=dlt.sources.incremental("open_time"),
        )
        resources.append(resource)
    load_info = pipeline.run(resources)
    return DltCandleLoad(
        destination_path=destination_path,
        submitted_rows=len(prepared_candles),
        load_ids=tuple(str(load_id) for load_id in load_info.loads_ids),
    )


@dlt.resource(
    name=DLT_TABLE_NAME,
    primary_key=["symbol", "interval", "open_time"],
    write_disposition="merge",
)
def bounded_candles(candles: Iterable[MarketCandle]) -> Iterable[dict[str, object]]:
    """Explicit backfills merge every supplied key, without a global time cursor."""
    for candle in candles:
        yield candle.model_dump(mode="json")


def load_bounded_candles(candles: Iterable[MarketCandle], destination: Path) -> None:
    """Load a fully validated bounded batch into a private candidate database."""
    pipeline = dlt.pipeline(
        pipeline_name="marketpulse_bounded_batch",
        pipelines_dir=str(destination.parent / ".dlt"),
        destination=dlt.destinations.duckdb(str(destination)),
        dataset_name=DLT_DATASET_NAME,
    )
    pipeline.run(bounded_candles(candles))
