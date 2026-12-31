import json
from datetime import timedelta

import pandas as pd
import pytest

from cloudpulse.detect import detect_compute, seasonal
from cloudpulse.evaluation import metrics
from cloudpulse.remediation import incident, patch
from cloudpulse.source import HOUR, START, encode, generate
from cloudpulse.stream import reason


@pytest.mark.parametrize("seed", [42, 13, 87, 119])
def test_runaway_against_same_workload_at_normal_load(seed):
    events, truth = generate(seed)
    charges = pd.DataFrame([e for e in events if not reason(encode(e))]).drop_duplicates(
        "x_EventId"
    )
    frame = pd.DataFrame(
        {
            "resource_id": charges.ResourceId,
            "hour_utc": pd.to_datetime(charges.ChargePeriodStart, utc=True).dt.tz_localize(None),
            "unit": charges.ConsumedUnit,
            "spend": charges.EffectiveCost,
            "replicas": charges.x_Replicas,
        }
    )
    hits, _, _ = detect_compute(frame)
    expected = next(row for row in truth["incidents"] if row["kind"] == "hpa")
    hours = pd.date_range(expected["start"], expected["end"], freq="h", inclusive="left")
    hours = hours.tz_localize(None)
    assert hits.resource_id.tolist() == [expected["resource"]] * 7
    assert hits.hour_utc.tolist() == hours.tolist()

    # Replace only the burst with observed spend and replicas from the same slots a week earlier.
    target = frame.resource_id.eq(expected["resource"])
    prior = frame.loc[target].set_index("hour_utc")
    columns = ["spend", "replicas"]
    normal = prior.loc[hours - timedelta(days=7), columns]
    assert normal.replicas.eq(4).all()
    mask = target & frame.hour_utc.isin(hours)
    frame.loc[mask, columns] = normal.to_numpy()
    control_hits, _, _ = detect_compute(frame)
    assert control_hits.empty


def test_causality():
    frame = pd.DataFrame(
        {
            "resource_id": "one",
            "hour_utc": pd.date_range("2026-01-01", periods=31 * 24, freq="h"),
            "spend": 1.0,
            "replicas": 4,
        }
    )
    expected = seasonal(frame)
    frame.loc[600:, "spend"] = 100
    actual = seasonal(frame)
    pd.testing.assert_frame_equal(expected.loc[:599], actual.loc[:599])
    assert actual.loc[600, "baseline"] == 1.0
    assert actual.loc[600, "z"] > 5


@pytest.mark.parametrize(
    "kind,resource",
    [
        ("hpa", "ml-inference-01"),
        ("orphan", "ebs-data-01"),
        ("orphan", "managed-disk-01"),
        ("tag_drift", "recommendations-01"),
        ("schema", "billing-export"),
        ("delivery", "billing-export"),
    ],
)
def test_incident_payload(kind, resource):
    row = incident(
        kind,
        resource,
        "service",
        "team",
        START,
        START + HOUR,
        "evidence",
        0,
        {"product": "commerce"},
        11,
    )
    assert "diff --git" in row["kubernetes_diff"] and "@@" in row["kubernetes_diff"]
    assert len(json.loads(row["slack_json"])["blocks"]) == 4
    assert ("/dev/null" in row["kubernetes_diff"]) == (kind == "orphan")


def test_review_boundary():
    with pytest.raises(ValueError):
        patch("hpa", "../outside", 0, {})
    with pytest.raises(ValueError):
        patch("orphan", "ml-inference-01", 0, {})
    with pytest.raises(ValueError):
        patch("hpa", "ml-inference-01", 29, {})


def test_matching_requires_time_and_identity():
    start = START.replace(tzinfo=None)
    truth = [dict(kind="a", resource="r", start=START.isoformat(), end=(START + HOUR).isoformat())]
    correct = ("a", "r", start, start + HOUR)
    late = ("a", "r", start + timedelta(days=2), start + timedelta(days=3))
    assert metrics([correct, correct], truth)["precision"] == 0.5
    assert metrics([late, ("b", "r", start, start + HOUR)], truth)["recall"] == 0
