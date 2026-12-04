# Implemented claims and remaining gates

| Claim | Code | Verification |
| --- | --- | --- |
| Bounded three-symbol daily plan | `batch.plan`, `Source`, CLI `batch-day --dry-run` | Unsafe/duplicate symbols, current date and explicit byte/file budget tests |
| Read-only range plan with explicit file/payload budgets | `planning.plan_range`, CLI `plan-range` | 39 cases in `tests/test_planning.py`; actual CLI `scripts/demo_plan.py` checks a 31-day/186-file manifest, deterministic reordered pairs, five rejection cases and unchanged existing data |
| Checksum-bound exact archives, explicit ms/us and decimal/UTC validation | `batch.read_archive`, `source_time`, existing checksum/HTTP/contract modules | Both date-unit fixtures; checksum, date, precision, OHLC and duplicate rejection |
| Bounded row quarantine with provenance and reconciled counts | `batch._typed_row`, `RowRejectionError`, `read_archive`, `run_batch` | `tests/test_quarantine.py`: 24 cases cover format-change first/last minutes, wrong units, fixed reasons, normalized/conflicting duplicates, multiline CSV record numbering, bounds, checksum-before-parse and complete trusted-byte preservation; actual CLI `scripts/demo_batch.py` retains checksum/source and four-row OHLC audit evidence |
| Idempotent bounded backfill without global-cursor skipping | `load_bounded_candles` | Later BTC then earlier ETH and corrected older key; two complete replay runs |
| Independent forward cursors plus explicit older/corrected backfills | `load_incremental_candles`, `load_bounded_candles`, `run_batch` | Five added real-dlt cases in `tests/test_dlt_candles.py` cover cross-symbol cursor isolation, sibling destinations, unsorted mixed overlap/replay, legacy state and empty no-op; `scripts/demo_backfill.py` runs six incremental Python processes and six archive CLI runs with persisted cursors, exact keys/values and preserved previous snapshot bytes |
| Trusted snapshot survives a failed update | `writer_lock`, `run_batch`, `current_snapshot` | Cross-process lock; failed checksum/rows/export preserve pointer and previous DB hash |
| DuckDB and partitioned Parquet counts reconcile | `build_analytics`, `run_batch` | Real fixture round trip, reference OHLC/volume, old snapshot reads; public 4,320-key run/replay |
| Partition-at-a-time export validates physical schema, UTC partition values, unique keys and full-row equality | `parquet.py`, `build_analytics`, `run_batch` | Eleven cases in `tests/test_parquet.py`, including same-count corruption with trusted-byte preservation; actual synthetic 31-day/93-partition diagnostic in `scripts/demo_parquet.py`; [contract and limits](BATCH_RUNBOOK.md#parquet-integrity) |
| Read-only symbol/day view and historical/partial/error states | `dashboard.py` | Streamlit AppTest filters, empty/corrupt pointer; actual browser screenshot |

Recorded public-source evidence is `public-run-2026-11-11.json`, with exact URLs,
SHA-256 values, bytes and accepted/replay counts. Synthetic fixture data is
explicitly labelled and is not exchange data. No throughput or business gain
is claimed. The existing 145 checks plus 17 batch/dashboard checks pass locally.

CORE09 integration passed at source `254f504ce6a0bf047b2e32c2220c25af23a0187b`:
[clean Linux CI](https://github.com/apoorvkumarvcd23-coder/marketpulse-lakehouse/actions/runs/43633564831),
[native public plus Linux offline evidence](clean-integration-2026-11-15.json)
and [runbook/screenshots](CLEAN_INTEGRATION.md). The real CLI rejects checksum and
typed-row faults without changing the pointer or any trusted snapshot file;
business-content hashes/counts survive replay, and opening/filtering the actual
browser leaves snapshot bytes unchanged. Both ms/us fixtures and all 162 checks
pass; the native public run/replay each contain 4,320 keys.

The [17 November bounded core audit](CORE_ACCEPTANCE.md) records fresh clean-clone
checks and public/offline replay; the acceptance commit needs passing CI before
the v0.1.0 tag (now available). Still required for v1.0.0: dbt, actual one-month
ingestion with measured/enforced resource budgets, broader
recovery/retention and full December release gates. Cloud/live streaming
and AI forecasting are unimplemented. A core tag does not complete these v1 gates.

On 21 November, 201 tests (162 existing plus 39 planning cases), lint, format
and doctor pass on Python 3.12.13/Windows. The actual installed range CLI plans
93 ZIPs and 93 checksums with a 97,612,800-byte payload cap; its canonical
manifest digest and native observations are in
[the planning report](month-plan-native-2026-11-21.json).
The existing real offline CLI/DuckDB/Parquet/browser walkthrough also passes.
CI repeats both demonstrations and retains the complete manifest/report in its
`marketpulse-clean-integration` artifact. This proves planning and data
preservation, not source existence, actual sizes, month-scale downloads,
retry traffic or expanded/storage output bounds.

On 25 November, row-level diagnostics extend the daily path while preserving
whole-batch rejection. [Native evidence](quarantine-native-2026-11-25.json)
records the full regression and actual offline CLI/DuckDB/Parquet/browser checks.
Quarantine counts describe a completely scanned verified archive, not partial
parsing, all requested archives or published rows. Structural/checksum failures
have no completed row audit. No new public-source download, month execution,
dbt, automated retention or v1.0.0 acceptance is claimed by this increment.
