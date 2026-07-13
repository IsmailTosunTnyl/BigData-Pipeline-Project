-- Silver: geolocation, DEDUPLICATED to one row per ZIP code prefix.
--
-- The raw table is the dirtiest input: ~1M rows of which roughly a quarter
-- are exact duplicates, and a single ZIP prefix appears with many slightly
-- different coordinates and city spellings. For joining to customers and
-- sellers we need exactly one row per prefix, so we aggregate:
--   coordinates -> average, city/state -> most frequent value (mode).

select
    geolocation_zip_code_prefix                       as zip_code_prefix,
    avg(geolocation_lat)                              as lat,
    avg(geolocation_lng)                              as lng,
    mode() within group (order by initcap(trim(geolocation_city)))  as city,
    mode() within group (order by upper(trim(geolocation_state)))   as state
from {{ source('raw', 'geolocation') }}
group by geolocation_zip_code_prefix
