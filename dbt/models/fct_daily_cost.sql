{{ config(materialized='incremental', unique_key='usage_day', incremental_strategy='delete+insert') }}
-- Replace whole days, including previously materialized aggregates when a late hour arrives.
select md5(concat_ws('|',hour_utc::date,service_key,team_key,pricing)) as daily_key,
    hour_utc::date as usage_day, service_key, team_key, pricing,
    sum(spend)::decimal(18,6) as spend, sum(list_cost)::decimal(18,6) as list_cost,
    count(*) as charges
from {{ ref('fct_hourly_usage') }}
group by 1,2,3,4,5
