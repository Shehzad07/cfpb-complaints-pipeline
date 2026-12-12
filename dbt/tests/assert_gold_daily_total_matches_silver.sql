-- Reconciliation: the daily totals in gold must add up to the dated rows in silver.
-- The test fails if this query returns any row.
with silver as (
    select count(*) as n
    from {{ source('silver', 'complaints') }}
    where date_received is not null
),
gold as (
    select coalesce(sum(complaints), 0) as n
    from {{ ref('complaints_per_day') }}
)
select silver.n as silver_rows, gold.n as gold_rows
from silver, gold
where silver.n <> gold.n
