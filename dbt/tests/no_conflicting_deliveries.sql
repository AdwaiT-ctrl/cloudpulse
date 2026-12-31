select event_id from {{ ref('bronze') }}
where rejection=''
group by event_id having count(distinct payload::varchar)>1
