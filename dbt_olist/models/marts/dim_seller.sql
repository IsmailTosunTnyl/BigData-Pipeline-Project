select
    seller_id,
    seller_city  as city,
    seller_state as state,
    seller_zip_code_prefix as zip_prefix
from {{ ref('stg_sellers') }}
