{{ config(materialized='incremental', unique_key='event_id', incremental_strategy='delete+insert') }}
select c.event_id,c.ChargePeriodStart as hour_utc,c.ResourceId as resource_id,
       s.service_key,d.team_key,c.x_Pricing as pricing,
       c.EffectiveCost as spend,c.ListCost as list_cost,c.ConsumedQuantity as quantity,
       c.ConsumedUnit as unit,c.x_Replicas as replicas,c.x_Attached as attached
from {{ ref('silver_charges') }} c
join {{ ref('dim_service') }} s on s.provider=c.ProviderName and s.service=c.ServiceName
join {{ ref('dim_team_scd2') }} d on c.cost_center=d.cost_center
  and c.ChargePeriodStart >= d.valid_from
  and (d.valid_to is null or c.ChargePeriodStart < d.valid_to)
{% if is_incremental() %}
where not exists (
  select 1 from {{ this }} f where f.event_id=c.event_id and f.team_key=d.team_key
)
{% endif %}
