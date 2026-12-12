#!/usr/bin/env bash
# Run from the repo root. Creates the dbt project in ./dbt
set -e
mkdir -p dbt/models/gold dbt/tests dbt/macros

cat > dbt/dbt_project.yml <<'EOF'
name: cfpb_dbt
version: "1.0.0"
config-version: 2
profile: cfpb_dbt

model-paths: ["models"]
test-paths: ["tests"]
macro-paths: ["macros"]
clean-targets: ["target", "dbt_packages"]

vars:
  min_complaints: 100   # companies with fewer complaints are left out of timely_response_rate

models:
  cfpb_dbt:
    gold:
      +materialized: table
      +schema: gold
EOF

cat > dbt/profiles.yml <<'EOF'
cfpb_dbt:
  target: dev
  outputs:
    dev:
      type: duckdb
      # Relative to the folder you run dbt from (the repo root).
      path: "{{ env_var('DUCKDB_PATH', 'include/data/warehouse.duckdb') }}"
      schema: main
      threads: 1   # DuckDB allows one writer at a time
EOF

cat > dbt/macros/generate_schema_name.sql <<'EOF'
{# Use the schema from the model config as-is (gold), instead of dbt's default <target>_<schema> #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
EOF

cat > dbt/models/sources.yml <<'EOF'
version: 2

sources:
  - name: silver
    schema: silver
    description: Cleaned, deduplicated complaints written by scripts/silver.py
    tables:
      - name: complaints
        columns:
          - name: complaint_id
            description: One row per complaint
            data_tests:
              - unique
              - not_null
          - name: date_received
            data_tests:
              - not_null
          - name: timely
            description: Whether the company responded on time
            data_tests:
              - accepted_values:
                  arguments:
                    values: ["Yes", "No"]
EOF

cat > dbt/models/gold/complaints_per_day.sql <<'EOF'
-- How many complaints were received each day.
-- Recent days look small because complaints are published with a delay.
select
    date_received,
    count(*) as complaints
from {{ source('silver', 'complaints') }}
where date_received is not null
group by date_received
order by date_received
EOF

cat > dbt/models/gold/top_companies.sql <<'EOF'
-- Which companies receive the most complaints.
select
    company,
    count(*) as complaints
from {{ source('silver', 'complaints') }}
where company is not null
group by company
order by complaints desc
EOF

cat > dbt/models/gold/top_issues.sql <<'EOF'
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
EOF

cat > dbt/models/gold/timely_response_rate.sql <<'EOF'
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
EOF

cat > dbt/models/gold/schema.yml <<'EOF'
version: 2

models:
  - name: complaints_per_day
    description: Complaints received per day
    columns:
      - name: date_received
        data_tests:
          - unique
          - not_null
      - name: complaints
        data_tests:
          - not_null

  - name: top_companies
    description: Complaint counts per company
    columns:
      - name: company
        data_tests:
          - unique
          - not_null
      - name: complaints
        data_tests:
          - not_null

  - name: top_issues
    description: Complaint counts per product and issue
    columns:
      - name: complaints
        data_tests:
          - not_null

  - name: timely_response_rate
    description: Timely-response percentage per company (companies above the minimum size only)
    columns:
      - name: company
        data_tests:
          - unique
          - not_null
      - name: timely_pct
        data_tests:
          - not_null
EOF

cat > dbt/tests/assert_gold_daily_total_matches_silver.sql <<'EOF'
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
EOF

cat > dbt/tests/assert_no_future_received_dates.sql <<'EOF'
-- A complaint cannot be received in the future (one day of slack for time zones).
select complaint_id, date_received
from {{ source('silver', 'complaints') }}
where date_received > current_date + interval 1 day
EOF

cat > dbt/tests/assert_timely_pct_between_0_and_100.sql <<'EOF'
-- A percentage must stay between 0 and 100.
select company, timely_pct
from {{ ref('timely_response_rate') }}
where timely_pct < 0 or timely_pct > 100
EOF

echo "dbt project created in ./dbt"