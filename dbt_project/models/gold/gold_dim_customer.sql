-- dbt version of dim_customer (written as gold_dim_customer so the
-- Spark-built star schema keeps working untouched).
select
    customer_id,
    customer_city as city,
    customer_state as state
from {{ source('silver', 'customers') }}
