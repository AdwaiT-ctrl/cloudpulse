{{ config(materialized='incremental', unique_key='event_id', incremental_strategy='delete+insert') }}
-- The immutable identity is the billing event, not a broker offset or an event-time watermark.
with valid as (
  select event_id, kafka_offset, payload
  from {{ ref('bronze') }} b
  where rejection = ''
  {% if is_incremental() %}
    and not exists (select 1 from {{ this }} s where s.event_id = b.event_id)
  {% endif %}
  qualify row_number() over (partition by event_id order by kafka_offset) = 1
)
select
    event_id, kafka_offset,
    {% for col in ['ProviderName','ServiceName','RegionId','ResourceId','BillingCurrency','ChargeCategory','PricingCategory','ConsumedUnit','x_Pricing','x_Producer'] %}
    payload ->> '{{ col }}' as {{ col }},
    {% endfor %}
    {% for col in ['ChargePeriodStart','ChargePeriodEnd','x_Arrival'] %}
    (payload ->> '{{ col }}')::timestamptz::timestamp as {{ col }},
    {% endfor %}
    {% for col in ['BilledCost','EffectiveCost','ListCost','ConsumedQuantity','x_BudgetUSD'] %}
    (payload ->> '{{ col }}')::decimal(18,6) as {{ col }},
    {% endfor %}
    (payload ->> 'x_Attached')::boolean as x_Attached,
    (payload ->> 'x_Replicas')::integer as x_Replicas,
    (payload -> 'Tags')::varchar as Tags,
    coalesce(nullif(payload ->> '$.Tags.cost_center',''),'unallocated') as cost_center,
    coalesce(nullif(payload ->> '$.Tags.owner_team',''),'unallocated') as owner_team
from valid
