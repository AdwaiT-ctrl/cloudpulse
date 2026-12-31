-- Simulation time, independent of the developer's wall clock.
select max(x_Arrival) as last_seen from {{ ref('silver_charges') }}
having max(ChargePeriodEnd) < max(x_Arrival)-interval '2 hours' or count(*)=0
