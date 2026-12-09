# MarketPulse Lakehouse

## December 2026 delivery

The December v1 target is a complete bounded local batch lakehouse. The earlier 90-day cloud/streaming roadmap remains a later phase, not a claim of delivered features.

See the [implementation plan and acceptance checks](docs/IMPLEMENTATION_PLAN.md).
The core demo target is **17 November 2026**; feature delivery and hardening
continue through **31 December 2026**. Completion requires verified evidence.

MarketPulse Lakehouse is a 90-day data-engineering portfolio project that will
turn public cryptocurrency market data into reliable, tested analytics.

The project follows the DataTalksClub Data Engineering Zoomcamp curriculum while
building one coherent system rather than a collection of unrelated exercises.

## Current status

**5 December: independent forward cursors and verified bounded backfills.**
The sample loader now scopes persistent cursors by symbol/interval; later BTC
cannot suppress earlier ETH. Mixed resources share one merge table while owning
separate incremental instances/state. The daily batch mode still explicitly merges
older keys and corrections. Six separate incremental processes and six actual
archive CLI runs verify overlap, older same-symbol data, correction/replay and
unchanged previous snapshots. See [the policy](docs/BATCH_RUNBOOK.md#cursor-and-backfill-policy)
and [native evidence](docs/backfill-native-2026-12-05.json).

**1 December: partition-at-a-time Parquet export and full-row reconciliation.**
Candidate snapshots now check physical schema, UTC partition values, unique keys
and every exported typed value before publication. SQL exports one partition at
a time with a configured DuckDB buffer budget. An offline 133,920-row/93-partition
diagnostic complements the daily CLI and replay checks; it is synthetic export
evidence, not actual month ingestion. See [the integrity contract](docs/BATCH_RUNBOOK.md#parquet-integrity)
and [native observations](docs/parquet-native-2026-12-01.json).

**25 November: bounded row quarantine with source provenance.** A fully scanned,
checksum-verified daily archive now reports every invalid CSV record, fixed
reason codes, field fingerprints and reconciled valid/duplicate/rejected counts.
Any rejected record rejects the entire batch and preserves the trusted snapshot.
Checksum failures never enter CSV parsing. See [diagnostics and recovery](docs/BATCH_RUNBOOK.md#row-quarantine)
and [native verification](docs/quarantine-native-2026-11-25.json).

**21 November: budgeted month-range dry-run planning.** Enumerate up to 31
completed UTC days for BTC/ETH/SOL, including ZIP and checksum URLs, safe relative
paths and per-file payload caps. Both file and byte budgets are required.
The command performs no downloads or data writes; actual month ingestion and
source availability are unverified. See [usage and limits](docs/BATCH_RUNBOOK.md#range-planning)
and [native verification](docs/month-plan-native-2026-11-21.json).

```powershell
uv run marketpulse plan-range --start 2025-01-01 --end 2025-02-01 --max-files 186 --max-bytes 100000000
```

This plans 93 archives plus 93 checksums with a 97,612,800-byte payload cap.
The [bounded core audit](docs/CORE_ACCEPTANCE.md) records the earlier clean-clone
checks and real offline/public CLI/browser runs; v0.1.0 is available.
dbt, actual month-scale ingestion and full v1.0.0 hardening remain December features.

**11 November 2026: runnable one-day BTC/ETH/SOL batch core.** Verified archives
flow through UTC/decimal validation, dlt business-key merge, partitioned Parquet
and DuckDB daily SQL summaries to a read-only Streamlit dashboard. A real
2025-01-01 run and replay each reconcile **4,320 unique candles**. Failed updates
retain the previous immutable snapshot. See [the batch runbook](docs/BATCH_RUNBOOK.md),
[recorded public-source evidence](docs/public-run-2026-11-11.json) and
[claim ledger](docs/CLAIM_EVIDENCE.md). See the 17 November audit for current core acceptance.

**15 November integration:** the [clean CLI/browser walkthrough](docs/CLEAN_INTEGRATION.md)
now passes on a fresh Linux checkout. Native public-source execution separately
verifies the 4,320-key replay, checksum/typed-row rejection with unchanged trusted
bytes, and four dashboard states. [Report and screenshots](docs/clean-integration-2026-11-15.json)
record both environments. The 17 November core audit adds a fresh native public replay.

```powershell
uv sync --locked
uv run marketpulse make-fixture
uv run marketpulse batch-day --date 2024-01-01 --fixture-dir data/fixture
uv run streamlit run src/marketpulse/dashboard.py --server.address 127.0.0.1
```

Open http://localhost:8501. The synthetic fixture deliberately contains only
three minutes per symbol; the view labels its incomplete historical coverage.
The earlier fixed-sample milestones below remain available as the offline baseline.

Day 10: each sample file now has a durable JSON manifest recording its source,
paths, attempts, checksums, row count, failures, and ordered status history.
Interrupted runs resume from the last safe checkpoint, while completed reruns
revalidate the cached bytes without creating another attempt.

Day 11: source files now land in an ignored, predictable raw data-lake layout
partitioned by source, dataset, interval, symbol, year, and month.

Day 12: trusted candles can now load incrementally into a local DuckDB table
through dlt, using an open_time cursor and the candle business key for merge.

Day 13: the local DuckDB table now has a read-only, parameterized candle
summary command for checking counts, price ranges, and volumes by UTC window.

Day 14: a complete local sample rerun is now proven idempotent: running the
same five trusted candles twice leaves five distinct candle business keys.

## Later cloud/streaming roadmap (not implemented)

1. Download two years of one-minute BTC/USDT, ETH/USDT, and SOL/USDT candles.
2. Verify source checksums and quarantine invalid data.
3. Store raw and processed data in a partitioned data lake.
4. Load queryable models into BigQuery.
5. Transform and test analytics models with dbt.
6. Process live aggregate trades with Redpanda and PyFlink.
7. Present price, volume, returns, volatility, and freshness in Streamlit.

## Safety and scope

- This project uses public market data only.
- It never accesses exchange accounts, API trading keys, or user funds.
- It does not execute trades or provide investment advice.
- Secrets, generated datasets, and the private learning journal are excluded
  from Git.

## Learning approach

The public repository contains professional implementation and operational
documentation. A separate private local journal explains every daily commit
from first principles and includes interview practice.

See [ROADMAP.md](ROADMAP.md) for the scheduled milestones.

## Check the local setup

Run the setup doctor from the repository root whenever a command behaves
unexpectedly or after cloning the project on another computer:

```powershell
uv run marketpulse doctor
```

It checks five deterministic requirements: Python 3.12, required project files,
project metadata, the `uv` lockfile, and Git exclusions for generated data,
private outputs, and `.env`. Every failure includes one repair hint. The doctor
is read-only: it does not start Docker, download data, inspect secrets, or make
network calls.

See the [Week 1 acceptance review](docs/reviews/week-01.md) for delivered
capabilities, verification commands, parser failure coverage, and the explicit
limits carried into Week 2.

## Fetch the learning sample

The first ingestion command uses Binance's public BTCUSDT one-minute file for
2024-01-01. A fixed historical date makes the result repeatable, and the
generated ZIP stays under the ignored `data/` directory.

```powershell
uv run marketpulse fetch-sample --limit 5
```

The command prints the archive path, number of parsed candles, first business
key, locally calculated SHA-256 fingerprint, `Official checksum: verified`, and
the durable manifest's path, status, and attempt count.
It downloads both the ZIP and Binance's matching `.CHECKSUM` through the bounded
HTTP client. Candidate files remain private until the checksum names the exact
source archive and the locally calculated digest matches. A mismatch preserves
the previous published pair and stops before parsing. See the
[sample ingestion guide](docs/ingestion/btcusdt-sample.md) for the source-to-contract
mapping and safety boundaries, and the
[HTTP reliability policy](docs/ingestion/http-reliability.md) for failure
classification and retry behavior. The
[checksum verification policy](docs/ingestion/checksum-verification.md) explains
the trust boundary, strict file format, cache behavior, and failure evidence.
The [ingestion manifest guide](docs/ingestion/manifest.md) explains every state,
restart decision, and the evidence kept after a failure.

The default location is now the raw data-lake partition for the file rather than
an unlabelled sample folder. See the [raw-lake layout guide](docs/storage/raw-lake-layout.md)
for the directory convention, safe path validation, and an interview-ready
explanation of the choice.

## Incremental local load

The first small incremental path loads already trusted candle records into an
ignored DuckDB database. It is local-only and intentionally remains separate
from raw source storage and manifest recovery:

    uv run marketpulse load-sample --limit 5

See the [dlt incremental loading guide](docs/ingestion/dlt-incremental.md) for
the cursor, merge key, local state location, and current limits.

## Inspect trusted local candles

After loading the learning sample, inspect a UTC time window without changing
the database:

```powershell
uv run marketpulse analyze-local --start 2024-01-01T00:00:00Z --end 2024-01-01T00:05:00Z
```

See the [local DuckDB analysis guide](docs/analysis/local-duckdb.md) for the
read-only boundary, parameterized query design, and empty-window behavior.

See the [idempotent local sample guide](docs/ingestion/idempotent-local-sample.md)
for the repeat-run command, observable stored total, and test boundary.

## Developer setup

The project uses [uv](https://docs.astral.sh/uv/) to install the correct Python
version and reproduce the same dependency versions on every machine.

```powershell
uv python install 3.12
uv sync --locked
uv run ruff format --check .
uv run ruff check .
uv run pytest
```

`uv.lock` must change in the same commit whenever project dependencies change.

## Local configuration

Configuration means the values that can change between a laptop, automated
tests, and production without changing the application code. Create a private
local `.env` file from the committed example before running the database:

```powershell
Copy-Item .env.example .env
```

The example contains only a clearly marked local-development password. Change
that value in `.env`; never add real cloud credentials or exchange keys to
`.env.example`. The application validates values at startup and masks the
PostgreSQL password in its safe diagnostic summary:

```powershell
uv run python -c "from marketpulse.config import get_settings; print(get_settings().public_summary())"
```

The real `.env` file, common credential formats, and the private `secrets/`
directory are ignored by Git. `.dockerignore` also prevents those files from
being sent into a future container-image build context.

## First data contract

`MarketCandle` is the boundary between untrusted source rows and trusted
pipeline data. It accepts only the three project symbols and one-minute
candles, preserves prices and volumes as decimals, normalizes timezone-aware
timestamps to UTC, and records source provenance.

```python
from marketpulse.contracts import MarketCandle
```

The natural uniqueness key is `(symbol, interval, open_time)`. Unsupported or
impossible records fail validation before they can reach storage. See the
[MarketCandle contract](docs/data-contracts/market-candle.md) for every field,
invariant, source mapping, and rejection rule.

## Local PostgreSQL

The database runs in Docker, so PostgreSQL does not need to be installed directly
on the computer. The published port is bound to `127.0.0.1`, which means it is
reachable from this computer but is not exposed to the local network.

```powershell
docker compose up -d --wait postgres
docker compose ps
docker compose exec -T postgres pg_isready -U marketpulse -d marketpulse
docker compose exec -T postgres psql -U marketpulse -d marketpulse -c "SELECT 1;"
docker compose down
```

The named `postgres-data` volume survives `docker compose down`. PostgreSQL now
receives its password from the private `.env` file; Compose stops with a useful
message if that required value is missing.

### Read chart data from a Parquet export

Use an immutable published export's `parquet` directory:

```sh
uv run marketpulse chart-parquet --parquet-root data/batch/runs/RUN_ID/parquet \
  --symbol BTCUSDT --date 2024-01-01 --start-hour 6 --end-hour 12
```

The command reads the exact symbol/date file and returns a JSON array with
UTC timestamps. The daily dashboard continues to use its DuckDB warehouse.
See the [route benchmark](docs/QUERY_FORMAT_BENCHMARK.md#direct-parquet-chart-reads).
