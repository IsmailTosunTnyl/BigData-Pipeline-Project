-- Silver: products, one row per product_id.
-- Fixes the source column-name typos ("lenght" -> "length") and keeps the
-- Portuguese category name; the English name is resolved in dim_products.

select
    product_id,
    nullif(trim(product_category_name), '')  as category_name_pt,
    product_name_lenght                      as product_name_length,
    product_description_lenght               as product_description_length,
    product_photos_qty,
    product_weight_g,
    product_length_cm,
    product_height_cm,
    product_width_cm
from {{ source('raw', 'products') }}
where product_id is not null
