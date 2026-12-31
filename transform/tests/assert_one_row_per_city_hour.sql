-- Fails if the dedup in staging ever lets the same city-hour through twice.
select city_id, observed_at, count(*) as n
from {{ ref('stg_air_quality_hourly') }}
group by 1, 2
having count(*) > 1
