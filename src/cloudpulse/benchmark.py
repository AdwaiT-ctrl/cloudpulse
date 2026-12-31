"""Measured, single-machine proof. Only this command and tests can read benchmark labels."""

import json
import os
import platform
import subprocess
import xml.etree.ElementTree as ET
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

from .assets import run
from .evaluation import evaluate
from .io import ROOT, atomic, read
from .lake import GRAINS, build, db
from .proof import late_proof
from .stream import seed


def replay():
    before = read("published.json")
    manifest = read("offsets.json")
    if before["landing"]["start"] != manifest["start"]:
        raise ValueError("Run the latest seed before testing replay")
    run()
    after = read("published.json")
    if before["tables"] != after["tables"] or before["summary"] != after["summary"]:
        raise ValueError("Replay changed Delta versions, hashes, row counts or spend")
    duplicates = {}
    with db() as con:
        for name, key in (GRAINS | {"finops_incidents": "incident_id"}).items():
            duplicates[name] = con.execute(
                f"select count(*)-count(distinct {key}) from {name}"
            ).fetchone()[0]
        duplicates["resource_hour"] = con.execute(
            "select count(*)-count(distinct(resource_id,hour_utc)) from fct_hourly_usage"
        ).fetchone()[0]
    if any(duplicates.values()):
        raise ValueError(str(duplicates))
    return {
        "offsets": [manifest["start"], manifest["stop"]],
        "same_tables": True,
        "duplicates": duplicates,
        "late_proof": late_proof(),
    }


def pytest_count():
    with TemporaryDirectory() as folder:
        out = Path(folder) / "tests.xml"
        subprocess.run(
            ["pytest", "-q", "-p", "no:cacheprovider", "--junitxml", str(out)],
            check=True,
            timeout=240,
        )
        suites = ET.parse(out).findall("testsuite")
        if not suites or any(
            int(s.get(k, 0)) for s in suites for k in ["skipped", "failures", "errors"]
        ):
            raise RuntimeError("Incomplete pytest suite")
        return sum(int(s.get("tests")) for s in suites)


def table(b):
    m = b["evaluation"]
    rows = [
        ("Redpanda messages", f"{b['events']:,}"),
        ("Producer throughput", f"{b['producer_eps']:,.0f} events/s"),
        ("Bronze throughput including MinIO readback", f"{b['bronze_eps']:,.0f} events/s"),
        ("Bronze through published Gold and API snapshot", f"{b['pipeline_seconds']:.3f} s"),
        ("p95 detection per hourly scoring batch", f"{b['p95_ms']:.3f} ms"),
        (
            "DLQ capture",
            f"{m['dlq_caught']}/{m['corrupt_events']} ({m['dlq_capture_pct']:.1f}%), {m['dlq_false_positives']} false positives",
        ),
        ("Duplicates after offset replay", str(sum(b["replay"]["duplicates"].values()))),
        ("Late charges recovered", str(b["replay"]["late_proof"]["backfilled"])),
        (
            "Incident precision / recall / F1",
            f"{m['precision']:.3f} / {m['recall']:.3f} / {m['f1']:.3f}",
        ),
        ("True / false positives / missed incidents", f"{m['tp']} / {m['fp']} / {m['fn']}"),
        ("Tests passed", f"{b['dbt_passed']} dbt + {b['pytest_passed']} pytest"),
    ]
    return "| Measurement | Result |\n| --- | ---: |\n" + "".join(
        f"| {key} | {value} |\n" for key, value in rows
    )


def benchmark():
    manifest = seed()
    os.environ["DBT_FULL_REFRESH"] = "true"
    try:
        timing = run()
    finally:
        os.environ.pop("DBT_FULL_REFRESH", None)
    report = read("published.json")
    checks = evaluate()
    if checks["dlq_false_positives"] or checks["dlq_capture_pct"] != 100:
        raise RuntimeError("Quarantine mismatch")
    n = manifest["events"]
    result = {
        **timing,
        **report["detector"],
        "events": n,
        "producer_eps": round(n / manifest["produce_seconds"], 2),
        "bronze_eps": round(n / report["landing"]["land_seconds"], 2),
        "seed": 42,
        "landing": report["landing"],
        "tables": report["tables"],
        "summary": report["summary"],
        "estimated_monthly_savings_usd": round(
            sum(r["monthly_savings_usd"] for r in report["incidents"]), 2
        ),
        "pricing_basis": "Illustrative USD, 30 HPA nights and 730 volume hours",
        "latency_scope": "Prepared hourly compute batch, forest decision function and policy filter",
        "duration_scope": "Dagster startup, broker read, Bronze, full dbt refresh, scoring, Delta and report",
        "evaluation": checks,
        "replay": replay(),
        "dbt_passed": build(),
        "pytest_passed": pytest_count(),
        "machine": platform.machine(),
        "python": platform.python_version(),
        "measured_at": datetime.now(UTC).isoformat(),
    }
    markdown = Path("README.md")
    text = markdown.read_text()
    start = "<!-- measurements -->"
    end = "<!-- /measurements -->"
    if text.count(start) != 1 or text.count(end) != 1:
        raise ValueError("Missing README benchmark block")
    text = text.split(start)[0] + start + "\n" + table(result) + end + text.split(end)[1]
    atomic(
        ROOT / "benchmarks.json",
        (json.dumps(result, indent=2, sort_keys=True) + "\n").encode(),
    )
    atomic(
        ROOT / "examples.json",
        (json.dumps(report["incidents"], indent=2, ensure_ascii=False) + "\n").encode(),
    )
    atomic(ROOT / "benchmarked.md", text.encode())
    return result
