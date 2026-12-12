-- Most common product and issue combinations.
select
    product,
    issue,
    count(*) as complaints
from {{ source('silver', 'complaints') }}
where product is not null
  and issue is not null
group by product, issue
order by complaints desc
