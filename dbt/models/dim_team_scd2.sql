-- Reconstruct boundaries in event time, including corrections to older periods.
with observations as (
  select distinct cost_center, owner_team, ChargePeriodStart as effective_at,
    case when cost_center='unallocated' then 0 else x_BudgetUSD end::decimal(18,6) as monthly_budget
  from {{ ref('silver_charges') }}
), changes as (
  select * from observations
  window w as (partition by cost_center order by effective_at)
  qualify lag(owner_team) over w is distinct from owner_team
       or lag(monthly_budget) over w is distinct from monthly_budget
)
select md5(cost_center || ':' || effective_at::varchar) as team_key,
    cost_center, owner_team, monthly_budget, effective_at as valid_from,
    lead(effective_at) over (partition by cost_center order by effective_at) as valid_to
from changes
