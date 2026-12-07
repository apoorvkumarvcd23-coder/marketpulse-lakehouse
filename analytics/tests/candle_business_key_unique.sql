select symbol, interval, open_time
from {{ ref('stg_candles') }}
group by symbol, interval, open_time
having count(*) > 1
