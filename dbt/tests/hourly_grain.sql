select resource_id,hour_utc from {{ ref('fct_hourly_usage') }}
group by 1,2 having count(*)<>1
