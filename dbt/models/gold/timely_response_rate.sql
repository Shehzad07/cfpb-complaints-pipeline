-- Share of complaints where the company responded on time.
select
    company,
    count(*) as complaints,
    count(*) filter (where timely = 'Yes') as timely_yes,
    round(100.0 * count(*) filter (where timely = 'Yes') / count(*), 2) as timely_pct
from {{ source('silver', 'complaints') }}
where company is not null
  and timely is not null
group by company
having count(*) >= {{ var('min_complaints') }}
order by complaints desc
