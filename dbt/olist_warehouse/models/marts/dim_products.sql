-- Gold: product dimension, one row per product_id.
-- Resolves the analysis-friendly English category name with a fallback
-- chain: translation -> Portuguese name -> 'unknown' (a few categories are
-- missing from the translation file, and ~600 products have no category).

select
    p.product_id,
    coalesce(t.category_name_en, p.category_name_pt, 'unknown') as category_name,
    p.category_name_pt,
    p.product_name_length,
    p.product_description_length,
    p.product_photos_qty,
    p.product_weight_g,
    p.product_length_cm,
    p.product_height_cm,
    p.product_width_cm
from {{ ref('stg_products') }} p
left join {{ ref('stg_category_translation') }} t using (category_name_pt)
