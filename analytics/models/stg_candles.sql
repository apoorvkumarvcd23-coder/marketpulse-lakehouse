select
    symbol, interval, open_time, close_time, trade_date,
    open, high, low, close, volume, quote_volume, trade_count,
    source_file, checksum, run_id, ingestion_time
from {{ source('published', 'typed_candles') }}
