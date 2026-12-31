"""Exercise out-of-order delivery in an isolated incremental warehouse."""

import os
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pyarrow.parquet as pq

from .io import ROOT


def late_proof():
    bronze = pq.read_table(ROOT / "bronze.parquet")
    with TemporaryDirectory() as folder:
        work = Path(folder)
        env = dict(
            os.environ,
            PULSE_WORK=folder,
            DBT_LOG_PATH=folder + "/logs",
            DBT_TARGET_PATH=folder + "/target",
        )

        def stage(table):
            pq.write_table(table, work / "bronze.parquet")
            cmd = ["dbt", "build", "--project-dir", "dbt", "--no-use-colors"]
            if Path("dbt/models/finops_incidents.sql").exists():
                cmd.extend(["--exclude", "finops_incidents"])
            result = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=240)
            if result.returncode:
                raise RuntimeError(result.stdout[-2200:] + result.stderr[-1000:])
            with duckdb.connect(folder + "/pulse.duckdb", read_only=True) as conn:
                return conn.execute("""select count(*),max(ChargePeriodStart),
                    (select sum(spend) from fct_daily_cost) from silver_charges""").fetchone()

        with duckdb.connect() as conn:
            conn.register("batch", bronze)
            timely = conn.execute("""select * from batch where rejection<>'' or
                (decode(raw)::json->>'x_Arrival')::timestamp <
                (decode(raw)::json->>'ChargePeriodEnd')::timestamp + interval '24 hours'""").to_arrow_table()
        a = stage(timely)
        b = stage(bronze)
        if b[0] - a[0] != 24 or a[1] != b[1] or b[2] <= a[2]:
            raise ValueError(f"Late arrival reconciliation failed: {a}, {b}")
        return {
            "backfilled": b[0] - a[0],
            "watermark": str(b[1]),
            "recovered_usd": str(b[2] - a[2]),
        }
