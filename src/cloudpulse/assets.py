"""An in-process Dagster job. Only small lineage and version records flow between assets."""

import time

from dagster import DagsterInstance, Definitions, asset, materialize

from .detect import detect
from .lake import GRAINS, build, publish
from .report import release_report
from .stream import land


@asset
def bronze():
    return land()


@asset
def silver(bronze):
    if bronze["events"] <= bronze["quarantined"]:
        raise ValueError("No valid input")
    tests = build("--select", "bronze", "silver_charges", "--indirect-selection", "cautious")
    return {"tests": tests, "tables": publish({"silver_charges": "event_id"})}


@asset
def gold(silver):
    grains = {name: key for name, key in GRAINS.items() if name != "silver_charges"}
    tests = build("--select", *grains)
    return {"tests": silver["tests"] + tests, "tables": silver["tables"] | publish(grains)}


@asset
def finops_incidents(gold):
    latency = detect()
    tests = build("--select", "finops_incidents")
    return {
        "dbt_tests": gold["tests"] + tests,
        "tables": gold["tables"] | publish({"finops_incidents": "incident_id"}),
        "detector": latency,
    }


@asset
def dashboard_release(bronze, finops_incidents):
    release_report(dict(landing=bronze, **finops_incidents))
    return finops_incidents


ASSETS = [bronze, silver, gold, finops_incidents, dashboard_release]
defs = Definitions(assets=ASSETS)


def run():
    start = time.perf_counter()
    with DagsterInstance.get() as instance:
        result = materialize(ASSETS, instance=instance)
        if not result.success:
            raise RuntimeError("Materialization failed")
    return {"run_id": result.run_id, "pipeline_seconds": round(time.perf_counter() - start, 4)}
