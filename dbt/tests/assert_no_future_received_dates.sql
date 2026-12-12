-- A complaint cannot be received in the future (one day of slack for time zones).
select complaint_id, date_received
from {{ source('silver', 'complaints') }}
where date_received > current_date + interval 1 day
