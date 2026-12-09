"""Read chart data from one immutable symbol and UTC-date partition."""

from datetime import date
from pathlib import Path

from marketpulse.contracts import MarketSymbol

CHART_SQL = (
    "SELECT open_time, CAST(close AS DOUBLE) AS close, CAST(volume AS DOUBLE) AS volume "
    "FROM {source} WHERE symbol=? AND trade_date=? AND date_part('hour',open_time)>=? "
    "AND date_part('hour',open_time)<? ORDER BY open_time LIMIT 1440"
)


def chart_partition(root: Path, symbol: MarketSymbol, day: date) -> Path:
    return root / f"symbol={symbol.value}" / f"trade_date={day.isoformat()}" / "part-00000.parquet"


def query_chart(connection, path: str, symbol: str, day: date, start: int, end: int):
    sql = CHART_SQL.format(source="read_parquet(?, hive_partitioning=false)")
    return connection.execute(sql, (path, symbol, day, start, end)).to_arrow_table()
