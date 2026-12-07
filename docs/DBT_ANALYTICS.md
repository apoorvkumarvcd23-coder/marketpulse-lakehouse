# Build local dbt analytics

After publishing a daily batch, install the locked analytics dependency group
and build against that batch root. Use a new output directory outside the batch
root for each build.

```sh
uv sync --locked --group analytics
uv run --group analytics python scripts/build_dbt.py --root data/batch --output artifacts/dbt-run
```

The selected DuckDB snapshot is attached read-only under `trusted_snapshot`.
dbt writes `marketpulse_analytics.duckdb`, its logs and its generated documentation
to the output directory. Run `dbt docs generate` through the wrapper so the
catalog and manifest describe the same source and output. Thirty-one-day data is
not required to exercise the dbt build.

`stg_candles` retains the full typed row and source metadata. The business grain
is one row per symbol, interval and UTC open time. `daily_market` reports
observed open-to-close return, sample standard deviation of adjacent within-day
minute log returns, observed candle count over 1,440 expected minutes, and the
latest candle and ingest timestamps. Gaps are excluded from the volatility
pairs and a day with fewer than two adjacent return observations has null
volatility. Partial days retain their observed return and completeness fraction.

`uv run --group analytics python scripts/demo_dbt.py --output artifacts/dbt.json`
generates checksum-bound synthetic archives and runs the actual batch and dbt
commands. It compares all nine typed rows and three daily summaries against an
independent Python reference, checks the generated catalog, and verifies all
26 source files by hash before and after the build.
