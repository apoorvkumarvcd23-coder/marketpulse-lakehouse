"""Read-only Streamlit view of one atomically published snapshot."""

import json
import os
from datetime import UTC, datetime
from pathlib import Path

import altair as alt
import duckdb
import streamlit as st

from marketpulse.batch import BatchError, current_snapshot


@st.cache_data(ttl=60, max_entries=64, show_spinner=False)
def query_snapshot(database: str, revision: tuple[int, int], sql: str, params: tuple = ()):
    """Cache bounded reads by snapshot filename and file revision, not batch root."""
    with duckdb.connect(database, read_only=True) as connection:
        connection.execute("SET TimeZone = 'UTC'")
        # Arrow returns typed values without Pandas in-place conversion warnings.
        return connection.execute(sql, params).to_arrow_table().to_pandas()


st.set_page_config(page_title="MarketPulse", layout="wide")
st.title("MarketPulse Lakehouse")
st.caption("Historical batch analytics · UTC · read-only · no investment advice")
root = Path(os.environ.get("MARKETPULSE_BATCH_ROOT", "data/batch"))
try:
    snapshot = current_snapshot(root)
    if snapshot is None:
        st.info("No published batch. Run the offline fixture quick start first.")
        st.stop()
    report = json.loads((snapshot / "report.json").read_text())
    st.caption(f"Snapshot {report['run_id']} · latest run: {report['mode']}")
    database = snapshot / "warehouse.duckdb"
    stat = database.stat()
    key = (str(database.resolve()), (stat.st_mtime_ns, stat.st_size))
    options = query_snapshot(
        *key, "SELECT DISTINCT symbol FROM marketpulse_data.daily_summary ORDER BY symbol"
    )
    if options.empty:
        st.info("The published warehouse contains no candle summaries.")
        st.stop()
    symbol = st.selectbox("Symbol", options["symbol"].tolist())
    days = query_snapshot(
        *key,
        "SELECT trade_date FROM marketpulse_data.daily_summary WHERE symbol=? "
        "ORDER BY trade_date DESC",
        (symbol,),
    )
    if days.empty:
        st.info("This symbol has no published UTC trading days.")
        st.stop()
    day = st.selectbox("UTC day", days["trade_date"].tolist())
    summary = query_snapshot(
        *key,
        "SELECT * FROM marketpulse_data.daily_summary WHERE symbol=? AND trade_date=?",
        (symbol, day),
    )
    if summary.empty:
        st.info("This symbol and UTC day have no published summary.")
        st.stop()
    st.dataframe(summary, hide_index=True)
    completeness = float(summary.iloc[0]["completeness"])
    if completeness < 1:
        st.warning(f"Partial historical day: {completeness:.2%} of 1440 minutes.")
    age = (datetime.now(UTC).date() - day).days
    st.info(f"Historical data: {age} days old. This is not a live market feed.")
    chart_metric = st.radio("Chart metric", ["Close (USDT)", "Base asset volume"], horizontal=True)
    start, end = st.slider("UTC hours", 0, 24, (0, 24))
    chart = query_snapshot(
        *key,
        "SELECT open_time, CAST(close AS DOUBLE) AS close, CAST(volume AS DOUBLE) AS volume "
        "FROM marketpulse_data.typed_candles "
        "WHERE symbol=? AND trade_date=? AND date_part('hour',open_time)>=? "
        "AND date_part('hour',open_time)<? ORDER BY open_time LIMIT 1440",
        (symbol, day, start, end),
    )
    if chart.empty:
        st.info("No candles fall within the selected UTC hours.")
        st.stop()
    field = "close" if chart_metric == "Close (USDT)" else "volume"
    st.altair_chart(
        alt.Chart(chart)
        .mark_line(point=True)
        .encode(
            x=alt.X("open_time:T", scale=alt.Scale(type="utc"), title="UTC time"),
            y=alt.Y(f"{field}:Q", scale=alt.Scale(zero=False), title=chart_metric),
        ),
        width="stretch",
    )
except (BatchError, OSError, ValueError, KeyError, duckdb.Error):
    st.error("The published snapshot could not be read. Check the batch report and rerun setup.")
