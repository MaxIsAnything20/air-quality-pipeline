select
    cast(run_started_at as timestamptz) as run_started_at,
    city_id, past_days, status, cast(rows as integer) as rows_loaded, error
from read_parquet('{{ var("lake") }}/ingest_runs.parquet')
