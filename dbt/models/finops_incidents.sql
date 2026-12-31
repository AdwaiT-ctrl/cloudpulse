select incident_id,kind,resource_id,service,team,
       window_start::timestamp as window_start,window_end::timestamp as window_end,
       root_cause,monthly_savings_usd::decimal(18,2) as monthly_savings_usd,
       review,kubernetes_diff,slack_json
from read_parquet('/state/incidents.parquet')
