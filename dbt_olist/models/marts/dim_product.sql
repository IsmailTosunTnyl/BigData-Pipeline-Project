select
    product_id, category_en,
    product_category_name as category_pt,
    product_weight_g, product_length_cm,
    product_height_cm, product_width_cm
from {{ ref('stg_products') }}
