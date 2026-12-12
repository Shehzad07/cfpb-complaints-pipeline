-- Which companies receive the most complaints.
select
    company,
    count(*) as complaints
from {{ source('silver', 'complaints') }}
where company is not null
group by company
order by complaints desc
