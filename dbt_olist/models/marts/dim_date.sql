select
    cast(strftime(d, '%Y%m%d') as integer) as date_key,
    d                                      as full_date,
    year(d)                                as year,
    month(d)                               as month,
    strftime(d, '%Y-%m')                   as year_month,
    dayofweek(d)                           as day_of_week
from (
    select unnest(generate_series(date '2016-01-01',
                                  date '2018-12-31',
                                  interval 1 day))::date as d
)
