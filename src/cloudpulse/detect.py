"""A time-causal compute detector plus explicit inventory, allocation and delivery checks."""

import time
from datetime import timedelta

import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest

from .io import ROOT
from .lake import db
from .remediation import incident

HOUR = timedelta(hours=1)
FEATURES = ["spend", "replicas", "z", "ratio"]


def seasonal(frame):
    f = frame.sort_values(["resource_id", "hour_utc"]).copy()
    f["spend"] = f.spend.astype(float)
    f["slot"] = f.hour_utc.dt.hour
    f["weekend"] = f.hour_utc.dt.dayofweek >= 5
    # Only earlier occurrences of this local workload's UTC seasonal slot are eligible.
    g = f.groupby(["resource_id", "slot", "weekend"]).spend
    f["baseline"] = g.transform(lambda s: s.shift().rolling(14, min_periods=3).mean())
    sigma = g.transform(lambda s: s.shift().rolling(14, min_periods=3).std())
    f["z"] = (f.spend - f.baseline) / sigma.clip(lower=0.1)
    f["ratio"] = f.spend / f.baseline.clip(lower=0.01)
    return f.dropna(subset=FEATURES)


def detect_compute(frame):
    f = seasonal(frame[frame.unit == "Pod-Hours"])
    split = frame.hour_utc.min().normalize() + timedelta(days=21)
    train = f[f.hour_utc < split]
    forest = IsolationForest(n_estimators=80, contamination=0.02, random_state=42, n_jobs=1)
    forest.fit(train[FEATURES].to_numpy(dtype=float))
    limits = train.groupby("resource_id").replicas.quantile(0.99).apply(np.ceil)
    hits = []
    durations = []
    for _, batch in f[f.hour_utc >= split].groupby("hour_utc", sort=True):
        start = time.perf_counter_ns()
        score = forest.decision_function(batch[FEATURES].to_numpy(dtype=float))
        anomalous = (
            (score < 0)
            & (batch.z > 5)
            & (batch.ratio > 2)
            & (batch.replicas > batch.resource_id.map(limits))
        )
        hits.extend(batch.index[anomalous].tolist())
        durations.append((time.perf_counter_ns() - start) / 1e6)
    return f.loc[hits], limits, durations


def windows(rows):
    for resource, g in rows.groupby("resource_id"):
        ordered = g.sort_values("hour_utc")
        for _, segment in ordered.groupby(ordered.hour_utc.diff().ne(HOUR).cumsum()):
            yield resource, segment


def detect():
    with db() as con:
        frame = con.execute("""select f.*,s.service,t.owner_team from fct_hourly_usage f
            join dim_team_scd2 t using(team_key) join dim_service s using(service_key)
            order by f.hour_utc,f.event_id""").df()
        owners = dict(
            con.execute(
                "select cost_center,owner_team from dim_team_scd2 where valid_to is null"
            ).fetchall()
        )
        faults = con.execute("""with records as (
            select payload->>'x_Producer' as producer,
            try_cast(payload->>'ChargePeriodEnd' as timestamp) as end_at,
            try_cast(payload->>'x_Arrival' as timestamp) as arrival,
            rejection,row_number() over(partition by event_id order by kafka_offset) as delivery
            from bronze)
            select producer,case when rejection<>'' then 'schema' else 'delivery' end as kind,
            min(end_at)-interval '1 hour',max(end_at),countif(rejection<>''),
            countif(delivery>1),countif(delivery=1 and arrival>=end_at+interval '24 hours')
            from records where rejection<>'' or delivery>1 or arrival>=end_at+interval '24 hours'
            group by 1,2 order by 1,2""").fetchall()
    hits, limits, durations = detect_compute(frame)
    out = []
    for kind, rows in [
        ("hpa", hits),
        ("orphan", frame[(frame.unit == "GiB-Hours") & ~frame.attached]),
        ("tag_drift", frame[frame.owner_team == "unallocated"]),
    ]:
        for resource, g in windows(rows):
            row = g.iloc[0]
            cap = 0
            savings = 0
            if kind == "hpa":
                cap = int(limits[resource])
                savings = ((g.replicas - cap) * g.spend / g.replicas).sum() * 30
                reason = f"Replicas reached {g.replicas.max()} with a peak seasonal z of {g.z.max():.1f}. Isolation Forest also flagged the burst. Cap at the training p99 of {cap} if this pattern recurs nightly."
            elif kind == "orphan":
                if len(g) < 24:
                    continue
                savings = g.spend.mean() * 730
                reason = f"{int(row.quantity)} GiB billed while detached for {len(g)} consecutive hours. Estimate assumes a full idle month."
            else:
                reason = f"Missing allocation tags left ${g.spend.sum():,.2f} outside team chargeback. Fixing attribution does not reduce billed spend."
            out.append(
                incident(
                    kind,
                    resource,
                    row.service,
                    row.owner_team,
                    row.hour_utc.to_pydatetime(),
                    g.hour_utc.max().to_pydatetime() + HOUR,
                    reason,
                    savings,
                    owners,
                    cap,
                )
            )
    for source, kind, start, end, bad, duplicate, late in faults:
        explanation = (
            f"{bad} invalid records quarantined. Inspect the Bronze rejection codes."
            if kind == "schema"
            else f"{duplicate} repeated deliveries and {late} late charges. Reconcile by event ID."
        )
        out.append(
            incident(
                kind, source, "billing-ingestion", "finops", start, end, explanation, 0, owners
            )
        )
    records = pd.DataFrame(out)
    records.to_parquet(ROOT / "incidents.parquet", index=False)
    return {
        "incident_count": len(out),
        "hourly_batches": len(durations),
        "p95_ms": round(float(np.percentile(durations, 95)), 4),
    }
