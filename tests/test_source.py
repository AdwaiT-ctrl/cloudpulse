from collections import Counter
from datetime import datetime

import pytest

from cloudpulse.source import Charge, encode, generate
from cloudpulse.stream import reason


@pytest.fixture(scope="module")
def batch():
    return generate()


def test_same_seed(batch):
    assert batch == generate(42)
    assert batch[0] != generate(43)[0]


def test_fault_isolation(batch):
    events, truth = batch
    assert {e["x_EventId"] for e in events if reason(encode(e))} == set(truth["corrupt"])
    assert len(truth["corrupt"]) == 24
    assert not any("truth" in e or "label" in e for e in events)
    assert all(
        len(e) == len(Charge.model_fields) for e in events if e["x_EventId"] not in truth["corrupt"]
    )


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("BilledCost", -1),
        ("Tags", True),
        ("EffectiveCost", "0"),
        ("ChargePeriodStart", None),
        ("PricingCategory", "Spot"),
        ("x_Attached", 1),
    ],
)
def test_rejections(batch, key, value):
    assert key in reason(encode(batch[0][0] | {key: value}))


def test_reject_non_json():
    assert "json_invalid" in reason(b"not json")


def test_arrival_and_repeat(batch):
    events, _ = batch
    times = [datetime.fromisoformat(e["x_Arrival"]) for e in events]
    assert times == sorted(times)
    delays = [
        (t - datetime.fromisoformat(e["ChargePeriodEnd"])).total_seconds() / 3600
        for t, e in zip(times, events, strict=True)
    ]
    assert {d for d in delays if d >= 24} == {24, 48, 72}
    assert Counter(Counter(e["x_EventId"] for e in events).values())[2] == 24


def test_anomaly_durations(batch):
    rows = batch[0]
    assert sum(r["x_Replicas"] == 28 for r in rows) == 7
    assert sum(not r["x_Attached"] for r in rows) == 2 * 14 * 24
    assert sum(not r["Tags"] for r in rows) == 9 * 24


def test_pricing(batch):
    rows = batch[0]
    assert {e["ProviderName"] for e in rows} == {"AWS", "Azure", "Google Cloud"}
    assert {e["PricingCategory"] for e in rows} == {"Dynamic", "Committed", "Standard"}
    assert all(e["EffectiveCost"] <= e["ListCost"] for e in rows)


def test_key_mismatch(batch):
    assert reason(encode(batch[0][0]), "different") == "x_EventId key_mismatch"
