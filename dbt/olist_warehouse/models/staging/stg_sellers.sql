-- Silver: sellers, one row per seller_id.

select
    seller_id,
    seller_zip_code_prefix          as zip_code_prefix,
    initcap(trim(seller_city))      as city,
    upper(trim(seller_state))       as state
from {{ source('raw', 'sellers') }}
where seller_id is not null
