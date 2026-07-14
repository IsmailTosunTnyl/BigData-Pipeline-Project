-- ~1.000.163 ham satırın çoğu aynı zip prefix için tekrarlanan lat/lng ölçümü.
-- Zip prefix'e göre gruplayıp ortalama alarak 19.015 benzersiz satıra indiriyoruz.
select
    geolocation_zip_code_prefix as zip_prefix,
    avg(geolocation_lat)        as lat,
    avg(geolocation_lng)        as lng,
    mode(geolocation_city)      as city,
    mode(geolocation_state)     as state
from {{ source('bronze', 'geolocation') }}
group by 1
