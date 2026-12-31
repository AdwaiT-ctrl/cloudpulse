select event_id from {{ ref('silver_charges') }} where least(BilledCost, EffectiveCost,ListCost)<0
union all select event_id from {{ ref('fct_hourly_usage') }} where spend<0
union all select daily_key from {{ ref('fct_daily_cost') }} where spend<0
