-- Silver: customers, one row per customer_id.
--
-- Olist quirk worth knowing: customer_id is really an order-scoped alias —
-- the same person gets a new customer_id on every order. The person is
-- identified by customer_unique_id, which we keep for "how many actual
-- customers" questions.

select
    customer_id,
    customer_unique_id,
    customer_zip_code_prefix          as zip_code_prefix,
    initcap(trim(customer_city))      as city,
    upper(trim(customer_state))       as state
from {{ source('raw', 'customers') }}
where customer_id is not null
