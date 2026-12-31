with facts as (select sum(spend) total,count(*) n from {{ ref('fct_hourly_usage') }}),
daily as (select sum(spend) total,sum(charges) n from {{ ref('fct_daily_cost') }}),
silver as (select sum(EffectiveCost) total,count(*) n from {{ ref('silver_charges') }}),
delivery as (select sum(received-rejected-duplicates) n from {{ ref('dq_sla_metrics') }})
select 1 from facts f, daily d, silver s, delivery q
where f.n<>s.n or f.n<>d.n or s.n<>q.n or s.total<>f.total or s.total<>d.total
