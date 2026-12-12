-- A percentage must stay between 0 and 100.
select company, timely_pct
from {{ ref('timely_response_rate') }}
where timely_pct < 0 or timely_pct > 100
