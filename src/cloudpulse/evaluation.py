"""Evaluation is downstream of detection. Match each label at most once."""

from datetime import UTC, datetime

import pyarrow.parquet as pq

from .io import ROOT, read
from .lake import db


def metrics(predicted, expected):
    remaining = list(expected)
    tp = 0
    for kind, resource, start, end in predicted:
        for label in remaining:
            if kind != label["kind"] or resource != label["resource"]:
                continue
            a, b = (
                datetime.fromisoformat(label[k]).astimezone(UTC).replace(tzinfo=None)
                for k in ("start", "end")
            )
            overlap = (min(b, end) - max(a, start)).total_seconds()
            span = (max(b, end) - min(a, start)).total_seconds()
            if span > 0 and overlap / span >= 0.5:
                remaining.remove(label)
                tp += 1
                break
    return {
        "tp": tp,
        "fp": len(predicted) - tp,
        "fn": len(remaining),
        "precision": tp / max(len(predicted), 1),
        "recall": tp / max(len(expected), 1),
        "f1": 2 * tp / max(len(expected) + len(predicted), 1),
    }


def evaluate():
    truth = read("evaluation/truth.json")
    with db() as con:
        detected = con.execute(
            "select kind,resource_id,window_start,window_end from finops_incidents order by window_start"
        ).fetchall()
    expected = set(truth["corrupt"])
    dlq = pq.read_table(ROOT / "bronze_dlq.parquet")
    rejected = set(dlq["event_id"].to_pylist())
    if dlq.num_rows != len(rejected):
        raise ValueError("Repeated quarantine IDs")
    result = metrics(detected, truth["incidents"])
    result.update(
        corrupt_events=len(expected),
        dlq_caught=len(rejected & expected),
        dlq_false_positives=len(rejected - expected),
        dlq_capture_pct=100 * len(rejected & expected) / max(1, len(expected)),
    )
    return result
