with ranked as (
  select coalesce(payload ->> 'x_Producer','unknown') as producer,
    try_cast(payload ->> 'x_Arrival' as timestamp) as arrived,
    try_cast(payload ->> 'ChargePeriodEnd' as timestamp) as end_at,
    rejection, row_number() over (partition by event_id order by kafka_offset) as delivery
  from {{ ref('bronze') }}
)
select md5(concat_ws('|',producer,arrived::date)) as dq_key,
   producer, arrived::date as arrival_day,count(*) as received,
   countif(rejection!='')::bigint as rejected,
   countif(delivery>1 and rejection='')::bigint as duplicates,
   countif(delivery=1 and rejection='' and arrived>=end_at+interval '24 hours')::bigint as late,
   max(date_diff('minute',end_at,arrived))::bigint as max_lag_minutes
from ranked group by 1,2,3
