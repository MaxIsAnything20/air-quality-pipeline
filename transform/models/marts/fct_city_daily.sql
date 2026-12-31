-- Daily rollup per city. completeness = share of the day's 24 hours present,
-- so a partial day (today, or an API gap) is visible instead of silently
-- dragging averages around.
select
    city_id,
    observed_date,
    count(*)                                      as hours_observed,
    round(count(*) / 24.0, 3)                     as completeness,
    round(avg(pm25_ugm3), 2)                      as pm25_avg,
    round(max(pm25_ugm3), 2)                      as pm25_max,
    round(avg(ozone_ugm3), 2)                     as ozone_avg,
    max(us_aqi)                                   as us_aqi_max,
    count(*) filter (where is_unhealthy_for_sensitive) as hours_over_100_aqi
from {{ ref('fct_air_quality_hourly') }}
group by 1, 2
