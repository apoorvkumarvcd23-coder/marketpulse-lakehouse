with minute_candles as (
    select *,
        lag(open_time) over (partition by symbol, trade_date order by open_time) as prior_time,
        lag(close) over (partition by symbol, trade_date order by open_time) as prior_close
    from {{ ref('stg_candles') }}
), daily as (
    select symbol, trade_date,
        count(*) as candle_count,
        1440 as expected_minutes,
        count(*) / 1440.0 as completeness,
        arg_min(open, open_time) as first_open,
        max(high) as high,
        min(low) as low,
        arg_max(close, open_time) as last_close,
        sum(volume) as total_volume,
        stddev_samp(case when open_time = prior_time + interval '1 minute'
            then ln(cast(close as double) / prior_close) end) as minute_log_return_volatility,
        max(open_time) as latest_candle_at,
        max(ingestion_time) as latest_ingested_at
    from minute_candles
    group by symbol, trade_date
)
select *, last_close / first_open - 1 as observed_open_to_close_return
from daily
