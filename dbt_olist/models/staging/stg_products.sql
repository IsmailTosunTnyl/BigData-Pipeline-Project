-- Portekizce kategori adına İngilizce çeviri ekleniyor; eksikse 'unknown'.
select
    p.*,
    coalesce(t.product_category_name_english, p.product_category_name, 'unknown') as category_en
from {{ source('bronze', 'products') }} p
left join {{ ref('stg_category_translation') }} t using (product_category_name)
