select incident_id from {{ ref('finops_incidents') }}
where monthly_savings_usd<0 or window_end<=window_start
   or not starts_with(kubernetes_diff,'diff --git a/infra/')
   or not json_valid(slack_json) or coalesce(json_array_length(slack_json,'$.blocks'),0)=0
