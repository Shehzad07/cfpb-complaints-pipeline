-- How many complaints were received each day.
-- Recent days look small because complaints are published with a delay.
select
    date_received,
    count(*) as complaints
from {{ source('silver', 'complaints') }}
where date_received is not null
group by date_received
order by date_received
