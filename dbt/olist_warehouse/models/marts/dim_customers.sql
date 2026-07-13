-- Gold: customer dimension, one row per customer_id (order-scoped key).
-- customer_unique_id identifies the actual person and is what distinct
-- customer counts should use. Coordinates come from the deduplicated
-- geolocation layer for map visualizations.

select
    c.customer_id,
    c.customer_unique_id,
    c.zip_code_prefix,
    c.city,
    c.state,
    g.lat,
    g.lng
from {{ ref('stg_customers') }} c
left join {{ ref('stg_geolocation') }} g using (zip_code_prefix)
