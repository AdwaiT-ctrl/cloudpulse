"""dbt quality gates, deterministic fingerprints and version-pinned local Delta tables."""

import hashlib
import json
import os
import subprocess

import duckdb
from deltalake import DeltaTable, write_deltalake

from .io import BUCKET, ROOT, read

GRAINS = {
    "silver_charges": "event_id",
    "dim_service": "service_key",
    "dim_team_scd2": "team_key",
    "fct_hourly_usage": "event_id",
    "fct_daily_cost": "daily_key",
    "dq_sla_metrics": "dq_key",
}


def db():
    return duckdb.connect(str(ROOT / "pulse.duckdb"), config={"threads": 2, "memory_limit": "1GB"})


def build(*selection):
    cmd = ["dbt", "build", "--project-dir", "dbt", "--no-use-colors", *selection]
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=300)
    if result.returncode:
        raise RuntimeError(result.stdout[-4000:] + result.stderr[-2000:])
    tests = [
        r for r in read("target/run_results.json")["results"] if r["unique_id"].startswith("test.")
    ]
    if not tests or any(r["status"] != "pass" for r in tests):
        raise RuntimeError("Quality gate failed")
    return len(tests)


def options():
    return {
        "AWS_ENDPOINT_URL": "http://minio:9000",
        "AWS_ACCESS_KEY_ID": os.environ["PULSE_KEY"],
        "AWS_SECRET_ACCESS_KEY": os.environ["PULSE_SECRET"],
        "AWS_REGION": "us-east-1",
        "AWS_ALLOW_HTTP": "true",
        "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
        "AWS_EC2_METADATA_DISABLED": "true",
        "AWS_CONDITIONAL_PUT": "etag",
    }


def uri(name):
    layer = "silver" if name == "silver_charges" else "gold"
    return f"s3://{BUCKET}/{layer}/{name}"


def fingerprint(table, key):
    values = table.sort_by(key).to_pylist()
    digest = hashlib.sha256(
        json.dumps(values, default=str, sort_keys=True, allow_nan=False).encode()
    )
    return digest.hexdigest()


def publish(grains):
    release = {}
    with db() as con:
        for name, key in grains.items():
            count, unique = con.execute(
                f"select count(*),count(distinct {key}) from {name}"
            ).fetchone()
            if unique != count:
                raise ValueError(f"Duplicate or null keys in {name}")
            table = con.execute(f"select * from {name} order by {key}").to_arrow_table()
            checksum = fingerprint(table, key)
            path = uri(name)
            if DeltaTable.is_deltatable(path, storage_options=options()):
                existing = DeltaTable(path, storage_options=options())
                if next(iter(existing.history(1))).get("content_sha256") == checksum:
                    release[name] = {
                        "version": existing.version(),
                        "rows": count,
                        "sha256": checksum,
                    }
                    continue
            from deltalake import CommitProperties

            write_deltalake(
                path,
                table,
                mode="overwrite",
                storage_options=options(),
                commit_properties=CommitProperties(custom_metadata={"content_sha256": checksum}),
            )
            latest = DeltaTable(path, storage_options=options())
            if fingerprint(latest.to_pyarrow_table(), key) != checksum:
                raise ValueError(f"Delta roundtrip mismatch {name}")
            release[name] = {"version": latest.version(), "rows": count, "sha256": checksum}
    return release
