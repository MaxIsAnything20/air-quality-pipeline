-- Last-30-complete-days comparison used by the dashboard.
with recent as (
    select *
    from {{ ref('fct_city_daily') }}
    where completeness = 1
      and observed_date > (select max(observed_date) from {{ ref('fct_city_daily') }} where completeness = 1) - interval 30 day
)
select
    c.city_id, c.city_name, c.region,
    count(*)                         as days,
    round(avg(r.pm25_avg), 2)        as pm25_avg_30d,
    max(r.pm25_max)                  as pm25_peak_30d,
    max(r.us_aqi_max)                as aqi_peak_30d,
    sum(r.hours_over_100_aqi)        as hours_over_100_aqi_30d,
    rank() over (order by avg(r.pm25_avg)) as cleanest_rank
from recent r
join {{ ref('dim_city') }} c using (city_id)
group by 1, 2, 3
