# One-day local batch core

Python 3.12 and uv are required. `uv sync --locked` installs the recorded versions.
No exchange accounts, API keys, Docker or paid services are required.

```powershell
uv run marketpulse make-fixture
uv run marketpulse batch-day --date 2024-01-01 --fixture-dir data/fixture
uv run marketpulse batch-day --date 2024-01-01 --fixture-dir data/fixture
uv run streamlit run src/marketpulse/dashboard.py --server.address 127.0.0.1
```

Each fixture run leaves nine unique candles, three per symbol, despite one
duplicate in each synthetic archive. Use a separate root for real public data:

```powershell
uv run marketpulse batch-day --date 2025-01-01 --dry-run
uv run marketpulse batch-day --date 2025-01-01 --root data/public-batch
uv run marketpulse batch-day --date 2025-01-01 --root data/public-batch
$env:MARKETPULSE_BATCH_ROOT = 'data/public-batch'
uv run streamlit run src/marketpulse/dashboard.py --server.address 127.0.0.1
```

One completed UTC date, one to three distinct supported pairs, six source files
including checksums, at most 1 MiB per ZIP and 2 MiB expanded per CSV. The planner
constructs only the fixed Binance spot/1m URLs. Public mode requires 1,440 unique
aligned minutes per symbol. Fixture mode intentionally permits incomplete days;
do not mix synthetic and public data in one root. All generated data is ignored.

[Binance's source specification](https://github.com/binance/binance-public-data)
defines microseconds from 1 January 2025; earlier spot archives use milliseconds.
The parser selects the explicit unit by archive date, checks date/minute bounds,
OHLC/volume rules, finite DECIMAL(38,8) values, and exact archive member/checksum.
Wrong units are rejected, not guessed. Duplicate identical keys are counted;
conflicting duplicates reject the batch. Invalid rows are collected within the
bounded archive, and the whole batch fails closed; valid rows are not salvaged.

## Cursor and backfill policy

The two loading modes have different purposes:

| Mode | State and merge policy |
| --- | --- |
| Sample `load-sample` / `load_incremental_candles` | Forward `open_time` cursor per `(symbol, interval)`; older rows in that same partition remain excluded |
| Explicit `batch-day` / `load_bounded_candles` | No time cursor; merge all validated supplied business keys, including older days and corrected values |

Both use `(symbol, interval, open_time)` in the same destination table. A later
BTC load cannot advance ETH or SOL's cursor. Each concurrently bound resource
has its own mutable Incremental instance as well as its own stable state name.
Input need not be sorted across or within partitions. Empty incremental input
is a no-op, not a pending-load recovery command. Submitted-row counts describe
inputs, not inserted/updated destination rows.

Forward mode is not a correction/upsert feed: dlt may deduplicate a seen key at
the cursor boundary, and older rows are filtered. Use explicit bounded mode for
late data or corrections, even for a symbol already loaded. A verified archive's
supplied key replaces that key's prior values; keys absent from the supplied
archive remain. This is merge, not a full-day deletion/replacement operation.
Conflicting duplicates within an archive still reject the entire batch.

The previous sample loader used resource `market_candles` with one global
cursor. New names are `market_candles_btcusdt_1m`, `..._ethusdt_1m` and
`..._solusdt_1m`. Old state is left intact and is not copied into those keys.
The first scoped load reprocesses every submitted key, merging into the existing
table without duplication. It can update a submitted existing value on that
first pass; afterwards each new cursor applies normally. No database or state
reset/deletion is required.

Run the synthetic persistent-state and archive demonstration in a new directory:

```powershell
uv run python scripts/demo_backfill.py --artifacts artifacts/backfill
```

It uses actual separate processes/dlt/DuckDB and the installed archive CLI,
without HTTP. Six incremental runs end with eight keys and three independently
verified cursors. Six daily runs load later BTC, earlier ETH and older BTC,
replay overlap, apply an older ETH correction and replay it, ending at nine
unique keys with matching typed/Parquet values. Every earlier snapshot file
remains byte-identical. Native observations are in
[the 5 December report](backfill-native-2026-12-05.json); CI retains a new
`backfill/backfill.json` artifact report for its own Linux execution.
The existing daily lock/publication gates remain; this is not a multiwriter,
arbitrary-range ingestion, month resource or full M10/v1 recovery claim.

## Parquet integrity

Before publishing `current.json`, a candidate must pass `parquet.validate_export`:
all sixteen physical column names/types (including DECIMAL(38,8) and zoned
timestamps), canonical `symbol=<pair>/trade_date=<UTC-date>/part-00000.parquet`
paths, agreement between physical partition values and UTC open dates, nonnull
unique `(symbol, interval, open_time)` keys with interval `1m`, and two-way
`EXCEPT ALL` equality across every typed column. Equal row counts alone do not
establish integrity. Validation reads physical columns with Hive overriding
disabled; normal dashboard consumers may still use Hive partition discovery.
A mismatch or export failure leaves the trusted pointer and earlier snapshot
bytes unchanged; the failed candidate is retained with `rejected.json`.

Export selects just one next partition key into Python, then streams that
partition's SQL result to a file, ordered by open time. Historical candles never
become a Python list/DataFrame. Export and reconciliation use one DuckDB thread,
a 256MB buffer setting and a task-owned temporary spill directory removed when
the connection closes. This is a DuckDB buffer budget, not a hard process RSS
limit; native allocations, the daily bounded parser/dlt load and source setup
have separate costs. A resource failure rejects publication safely. Snapshot
creation still copies the previous warehouse and re-exports all partitions:
this is not incremental file reuse, zero-copy history or a total disk bound.
Key selection and reconciliation can scan historical tables more than once.

Reproduce the offline synthetic history diagnostic:

```powershell
uv run python scripts/demo_parquet.py --output artifacts/parquet-history.json
```

It generates 31 days of three-symbol minute rows directly in SQL, exports 133,920
keys to 93 partitions and reconciles all values. Tracemalloc measures only Python
allocations during export/reconciliation with an 8 MiB diagnostic ceiling; it
excludes source creation and DuckDB/native buffers. Single-run timings are
observations, not fair throughput benchmarks. [Native evidence](parquet-native-2026-12-01.json)
records this run separately from the actual daily CLI/dlt/replay/browser checks.
The synthetic diagnostic is repeated in clean CI and retained in its integration
artifact. It does not prove actual month downloads, dlt month-scale memory,
M09 resource gates, multi-writer recovery, retention or a complete v1 release.

## Row quarantine

After a checksum-verified archive is completely scanned, any invalid records
produce `runs/<id>/quarantine.json` alongside `rejected.json` and the candidate
raw archive. The audit identifies the fixed source URL, pair, UTC date, ZIP/CSV
member, SHA-256 and explicit timestamp unit. Each rejection has a one-based CSV
record number (not a physical line number), a reason code and a SHA-256 of its
UTF-8 compact JSON parsed string-field list. It does not copy raw field values
or exception text. Inspect the retained candidate source locally when needed.

Reasons are `column_count`, `invalid_timestamp`, `invalid_interval`,
`invalid_typed_candle`, `decimal_magnitude`, `decimal_precision` and
`conflicting_duplicate`. Normalized identical duplicate values count as
duplicates; conflicting values count as rejected records. Counts reconcile as
`input_rows = valid_unique_rows + duplicate_rows + rejected_rows`;
`published_rows` is always zero in a quarantine audit. At most 2,880 records
are scanned, within the existing 1 MiB ZIP/2 MiB expanded CSV limits.

Source reports retain checksum/validation status and row counts. A checksum
failure reports `rejected` / `not_started` with null row counts: unverified
bytes never reach CSV parsing. Invalid ZIP structure, CSV syntax, encoding or
row-budget failures abort an incomplete scan and have no completed row audit.
Their validation remains `not_completed`; an `unverified` checksum status means
the archive validation did not return a completed result, not necessarily a
digest mismatch. Earlier scanned rejects are not presented as complete counts.

Processing stops at the first failed source archive; other source archives may
remain unscanned. The audit covers that archive, not all requested files. Every
archive must pass before the candidate database is loaded. The previous pointer,
database, Parquet and reports remain unchanged even when the rejected archive
also contains valid rows. Correct the source/checksum and rerun normally; there
is no automatic promotion, partial-row import or retention job. The actual CLI
walkthrough records checksum and four-record OHLC rejection evidence in its
`integration.json`, with the existing trusted-byte and browser checks.

## Publication and recovery

An OS-owned writer lock serializes a root across processes and releases on exit
or crash. Never delete `.writer.lock` to bypass an active writer. Reads resolve
`current.json` once and open the snapshot's database read-only. Each candidate
run has a unique `runs/<id>/` directory containing raw archives, a copied prior
database, a fresh Parquet export and a reconciliation report. All requested
archives validate before any candidate load. The dlt bounded resource merges
every supplied `(symbol, interval, open_time)` key without the legacy global
cursor, so older-symbol backfills and explicit corrections are accepted.

Only after unique/database/Parquet counts match is `current.json` atomically
replaced. Download, checksum, row, database or export failures leave that pointer
and the previous snapshot untouched. `rejected.json` and candidate raw bytes stay
in the failed run for diagnosis. Incomplete/orphan runs are never automatically
promoted. A crashed run can be retried normally after its process releases the
lock. This local filesystem design does not claim distributed transactions or
power-loss durability. Old snapshots consume disk; retain them until readers
finish, then manually remove only known unused generations. Automated retention,
multi-month budgets and broader crash drills are later work.

## Analytics and checks

`marketpulse_data.typed_candles` exposes UTC timestamps, decimal prices/volumes,
provenance and business keys. Partitioned Parquet uses symbol and UTC date.
`marketpulse_data.daily_summary` calculates OHLC, base volume, return and minute
completeness. The dashboard filters symbol/date, shows partial/historical/error
states and reads only. It supplies no forecasts, live feed or investment advice.
The old sample CLI/database/cursor semantics remain separate and unchanged.

```powershell
uv run ruff check .
uv run ruff format --check src tests
uv run pytest -q
uv run marketpulse doctor
```

New clones retain LF text on Windows via `.gitattributes`, matching Ruff's
configured format. In an older CRLF checkout use `--config "format.line-ending='auto'"`
for a local format check, or use a fresh clone without rewriting user edits.
If a pre-existing system pytest temp directory is inaccessible,
create `artifacts/` and pass a fresh `--basetemp artifacts/check-<unique-name>`.
CI runs on a clean Linux checkout, without live public downloads.

Actual public-source dashboard, 11 November 2026:

![Public one-day dashboard](marketpulse-public-day.png)

The [CORE09 clean CLI/browser walkthrough](CLEAN_INTEGRATION.md) is verified with
separate native public-source and Linux offline evidence. The later
[bounded core audit](CORE_ACCEPTANCE.md) records acceptance; v0.1.0 is available.
The full December release remains open.

## Range planning

The always-read-only `plan-range` command enumerates candidate source files
without creating directories, reading databases, downloading files or modifying
existing data. Start is inclusive and end is exclusive. Dates must be canonical
`YYYY-MM-DD`, at least 2020-01-01, spanning 1–31 completed UTC days. The exclusive
end may be today in UTC. Pairs must be distinct BTCUSDT, ETHUSDT or SOLUSDT.

```powershell
uv run marketpulse plan-range --start 2025-01-01 --end 2025-02-01 --max-files 186 --max-bytes 100000000
```

Both budgets are required positive whole numbers. Every archive includes a
separate checksum entry: one ZIP is capped at 1,048,576 bytes and its checksum
at 1,024 bytes. This example plans 93 archives, 186 files in total and
97,612,800 payload bytes. A file budget of 185 or byte budget of 97,612,799
rejects the request with exit 2 and no partial JSON on stdout.

Files are ordered by date, sorted pair, then archive/checksum. Each entry has
its fixed Binance HTTPS URL, explicit ms/us timestamp unit, payload cap and
candidate relative path `raw/source=binance/symbol=<pair>/date=<date>/<filename>`.
There is no arbitrary host/path option. No files are written at these paths.
The output records the supplied budgets and that source availability was not
checked. Reordering supplied pairs produces the same manifest.

These are accepted source-file payload caps, not observed file sizes, retry
traffic, expanded CSV or warehouse/snapshot storage estimates. No source
existence check or actual month ingestion occurs. The daily `batch-day`
workflow above remains the execution path; M09 will add and verify month
execution and resource accounting separately.

Reproduce the installed CLI walkthrough in a new artifact directory:

```powershell
uv run python scripts/demo_plan.py --artifacts artifacts/month-plan
```

It runs the actual CLI, checks the full month and five invalid requests,
verifies repeatability and preserves sentinel pointer/database bytes and the
entire existing data-file set. It writes a canonical UTF-8/LF manifest and
verification report only to the explicitly requested new artifact directory.
CI retains both JSON files alongside the existing offline core integration.
