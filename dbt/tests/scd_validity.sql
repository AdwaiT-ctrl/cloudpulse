select cost_center from {{ ref('dim_team_scd2') }}
group by cost_center having countif(valid_to is null)<>1 or bool_or(valid_from>=valid_to)
union all
select s.cost_center from {{ ref('silver_charges') }} s
join {{ ref('fct_hourly_usage') }} f using(event_id)
join {{ ref('dim_team_scd2') }} t using(team_key)
where s.owner_team<>t.owner_team or f.hour_utc<t.valid_from or f.hour_utc>=t.valid_to
