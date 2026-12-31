select city_id, name as city_name, region, cast(lat as double) as latitude, cast(lon as double) as longitude
from read_parquet('{{ var("lake") }}/cities.parquet')
