-- Hourly readings with EPA categories. AQI bands follow the EPA's US AQI
-- breakpoints; PM2.5 bands use the 2024 revised 24-hour breakpoints.
select
    h.city_id,
    h.observed_at,
    -- Day boundaries in UTC. Casting a timestamptz to date uses the session
    -- time zone, which made the DST fall-back day 25 hours long in local time.
    cast(timezone('UTC', h.observed_at) as date) as observed_date,
    h.pm25_ugm3, h.pm10_ugm3, h.ozone_ugm3, h.no2_ugm3, h.us_aqi,
    case
        when h.us_aqi is null then null
        when h.us_aqi <= 50  then 'Good'
        when h.us_aqi <= 100 then 'Moderate'
        when h.us_aqi <= 150 then 'Unhealthy for Sensitive Groups'
        when h.us_aqi <= 200 then 'Unhealthy'
        when h.us_aqi <= 300 then 'Very Unhealthy'
        else 'Hazardous'
    end as aqi_category,
    h.us_aqi > 100 as is_unhealthy_for_sensitive
from {{ ref('stg_air_quality_hourly') }} h
