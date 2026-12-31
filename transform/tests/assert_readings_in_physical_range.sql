-- Concentrations can't be negative, and values far above anything recorded
-- in a city point to a unit or parsing bug, not real air.
select *
from {{ ref('stg_air_quality_hourly') }}
where pm25_ugm3 < 0 or pm25_ugm3 > 1000
   or pm10_ugm3 < 0 or pm10_ugm3 > 2000
   or ozone_ugm3 < 0 or ozone_ugm3 > 1000
   or no2_ugm3 < 0 or no2_ugm3 > 1000
   or us_aqi < 0 or us_aqi > 500
