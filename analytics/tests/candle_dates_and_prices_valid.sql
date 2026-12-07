select *
from {{ ref('stg_candles') }}
where trade_date is distinct from cast(open_time at time zone 'UTC' as date)
    or close_time is null or close_time <= open_time
    or open is null or high is null or low is null or close is null
    or low <= 0 or low > least(open, close) or high < greatest(open, close)
    or volume is null or volume < 0
