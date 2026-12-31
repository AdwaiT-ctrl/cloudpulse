"""Serve a consistent cross-table snapshot, verified against the selected Delta versions."""

import json
from datetime import UTC, datetime

import duckdb
from deltalake import DeltaTable

from .io import ROOT, atomic, client, put
from .lake import GRAINS, fingerprint, options, uri
from .source import encode


def snapshot(release):
    def rows(sql):
        return json.loads(
            db.execute(sql).df().to_json(orient="records", date_format="iso", double_precision=6)
        )

    with duckdb.connect(config={"threads": 2}) as db:
        for name, meta in release.items():
            table = DeltaTable(
                uri(name), version=meta["version"], storage_options=options()
            ).to_pyarrow_table()
            if fingerprint(table, GRAINS.get(name, "incident_id")) != meta["sha256"]:
                raise ValueError(f"Release integrity failure: {name}")
            db.register(name, table)
        daily = rows("""select strftime(usage_day,'%Y-%m-%d') as day, service,provider,owner_team as team, pricing,
            cost_center,spend,list_cost,charges from fct_daily_cost
            join dim_team_scd2 using(team_key) join dim_service using(service_key)
            order by usage_day, service""")
        summary = rows("""with days as (select usage_day as day,sum(spend) as amount from fct_daily_cost group by 1),
          clock as (select max(day) as last_day from days),
          totals as (select last_day, sum(amount) filter(where day>=date_trunc('month',last_day)) as mtd,
            avg(amount) filter(where day>last_day-7) as burn from days,clock group by last_day)
          select strftime(last_day,'%Y-%m-%d') as as_of,mtd,burn,
            mtd+burn*(last_day_of_month-last_day) as forecast,
            (select sum(monthly_budget) from dim_team_scd2 where valid_to is null) as budget
          from (select *,last_day(last_day) last_day_of_month from totals)""")[0]
        incidents = rows("select * from finops_incidents order by window_start desc,incident_id")
        for i in incidents:
            i["slack"] = json.loads(i.pop("slack_json"))
        quality = rows("select * from dq_sla_metrics order by arrival_day,producer")
        causes = rows("""select rejection as reason,count(*) as events from read_parquet('/state/bronze.parquet')
           where rejection<>'' group by 1 order by 1""")
        return dict(
            summary=summary, daily=daily, incidents=incidents, quality=quality, rejections=causes
        )


def release_report(metadata):
    report = snapshot(metadata["tables"])
    report.update(metadata, generated_at=datetime.now(UTC).isoformat())
    blob = encode(report)
    put(client(), "manifests/latest.json", blob)
    atomic(ROOT / "published.json", blob)
