# Local incremental loading with dlt

dlt is a Python loading library. In this project it is a small, local bridge
between trusted MarketCandle records and a queryable DuckDB table. It does not
replace the raw ZIP, checksum verification, or Day 10 ingestion manifest.

The first run writes validated candle records to an ignored DuckDB database:

    trusted MarketCandle records
      -> dlt resource with an open_time cursor
      -> merge using (symbol, interval, open_time)
      -> data/dlt/marketpulse.duckdb

An incremental cursor is the last open_time dlt saved after a successful load
for one symbol/interval resource. Since 5 December, BTC, ETH and SOL have
independent cursor state and fresh incremental instances, while merging into
one table. Later BTC cannot hide earlier ETH. Within that same partition, rows
older than the saved cursor are still skipped; a seen key at the boundary may
also be deduplicated. Forward mode is not a correction feed.

Use the explicit bounded daily archive mode for late data or corrected keys:
it merges every validated supplied key without applying a time cursor.
See [cursor/backfill policy and legacy-state migration](../BATCH_RUNBOOK.md#cursor-and-backfill-policy).

## Run it

    uv run marketpulse load-sample --limit 5

The command first uses the existing trusted sample flow: it downloads or
revalidates the raw Binance archive, validates its candles, and then loads those
candles into the local DuckDB destination. Both the database and dlt working
state live under ignored data paths and are never committed.

To keep an experiment separate, provide explicit locations:

    uv run marketpulse load-sample --output-dir data/raw-experiment --destination data/dlt-experiment/candles.duckdb --limit 1

## What the code guarantees today

- incremental_candles converts only trusted MarketCandle objects to JSON-safe
  records.
- open_time is dlt's persistent cursor per symbol/interval, not a global watermark.
- (symbol, interval, open_time) is the primary business key used for merge.
- The destination database name and dataset name intentionally differ. DuckDB
  treats a same-named database catalog and schema as ambiguous.
- Focused real-dlt tests cover first load, mixed unsorted overlap, independent
  symbols/destinations, legacy state, empty no-op and the CLI handoff.

## Current boundary

This is a deliberately small local example. It proves incremental state and
merge semantics before Day 13 introduces interactive DuckDB analysis. It is not
the historical Spark backfill or a multi-worker coordinator. The raw ZIP and
manifest remain the provenance and recovery layers; dlt is the incremental
loading layer.

## Interview-sized explanation

"I used dlt for a narrow incremental loading boundary. Separate symbol/interval
cursors on candle open_time avoid resubmitting old records after a successful run, and the candle
business key is configured for merge so boundary overlap does not create a
second logical candle. I kept raw source storage and the ingestion manifest
separate because they answer different questions: source provenance and
recovery versus incremental warehouse loading."
