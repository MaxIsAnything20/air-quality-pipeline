-- One row per city per hour. Keeps the most recently ingested version of an
-- hour (Open-Meteo revises recent hours) and drops hours with no readings.
with raw as (
    select *
    from read_parquet('{{ var("lake") }}/air_quality_hourly/*/*.parquet', hive_partitioning = false)
),
ranked as (
    select
        city_id,
        cast(observed_at as timestamptz)            as observed_at,
        cast(pm2_5 as double)                       as pm25_ugm3,
        cast(pm10 as double)                        as pm10_ugm3,
        cast(ozone as double)                       as ozone_ugm3,
        cast(nitrogen_dioxide as double)            as no2_ugm3,
        cast(us_aqi as integer)                     as us_aqi,
        cast(ingested_at as timestamptz)            as ingested_at,
        row_number() over (partition by city_id, observed_at order by ingested_at desc) as rn
    from raw
)
select * exclude (rn)
from ranked
where rn = 1
  and coalesce(pm25_ugm3, pm10_ugm3, ozone_ugm3, no2_ugm3, us_aqi) is not null
