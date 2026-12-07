select *
from {{ ref('daily_market') }}
where candle_count not between 1 and expected_minutes
    or completeness not between 0 and 1
    or first_open <= 0 or last_close <= 0
    or minute_log_return_volatility < 0
