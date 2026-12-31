"""Read-only API over the last fully materialized release."""

import json
from typing import Literal

from fastapi import FastAPI, HTTPException, Response

from .io import read

app = FastAPI(
    title="CloudPulse",
    version="1.0.0",
    description="Simulated USD charges in UTC. Review-only incident proposals.",
)


def current():
    try:
        return read("published.json")
    except (OSError, json.JSONDecodeError) as exc:
        raise HTTPException(503, "Awaiting the first complete release") from exc


@app.get("/health")
def health():
    try:
        report = current()
    except HTTPException:
        return {"healthy": True, "ready": False}
    return {"healthy": True, "ready": True, "published": report["generated_at"]}


@app.get("/v1/report")
def report(response: Response):
    response.headers["Cache-Control"] = "no-store"
    return current()


@app.get("/v1/budget")
def budget():
    return current()["summary"]


@app.get("/v1/costs")
def costs(group: Literal["team", "service", "pricing", "provider"] = "team"):
    totals = {}
    for r in current()["daily"]:
        totals[r[group]] = totals.get(r[group], 0) + round(r["spend"] * 1_000_000)
    return [
        {"group": g, "usd": v / 1_000_000} for g, v in sorted(totals.items(), key=lambda p: -p[1])
    ]


@app.get("/v1/quality")
def quality():
    data = current()
    return {k: data[k] for k in ("quality", "rejections", "landing", "dbt_tests")}


@app.get("/v1/incidents")
def incidents():
    return current()["incidents"]


@app.get("/v1/incidents/{incident_id}")
def detail(incident_id: str):
    for row in incidents():
        if row["incident_id"] == incident_id:
            return row
    raise HTTPException(404, "Unknown incident")
