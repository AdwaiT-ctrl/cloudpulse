"""FOCUS 1.0 subset and deterministic producer. Clock and monetary units are UTC and USD."""

import json
import math
import random
from datetime import UTC, datetime, timedelta
from typing import Annotated, Literal, Self

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

START = datetime(2026, 1, 5, tzinfo=UTC)
HOUR = timedelta(hours=1)
PROVIDERS = [
    ("AWS", "us-east-1", 0.68),
    ("Azure", "eastus", 0.71),
    ("Google Cloud", "us-east1", 0.64),
]
PRICES = {"On-Demand": "Standard", "Reserved": "Committed", "Spot": "Dynamic"}
NonNegative = Annotated[float, Field(ge=0, allow_inf_nan=False)]
Name = Annotated[str, Field(min_length=1, max_length=128)]


class Charge(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    ProviderName: Literal["AWS", "Azure", "Google Cloud"]
    ServiceName: Name
    ResourceId: Name
    RegionId: Name
    ChargePeriodStart: AwareDatetime
    ChargePeriodEnd: AwareDatetime
    ChargeCategory: Literal["Usage"]
    BillingCurrency: Literal["USD"]
    BilledCost: NonNegative
    EffectiveCost: NonNegative
    ListCost: NonNegative
    PricingCategory: Literal["Standard", "Committed", "Dynamic"]
    ConsumedQuantity: NonNegative
    ConsumedUnit: Literal["Pod-Hours", "GiB-Hours"]
    Tags: dict[str, str]
    x_EventId: Name
    x_Pricing: Literal["On-Demand", "Reserved", "Spot"]
    x_Replicas: Annotated[int, Field(ge=0)]
    x_Attached: bool
    x_Arrival: AwareDatetime
    x_BudgetUSD: NonNegative
    x_Producer: Name

    @model_validator(mode="after")
    def check(self) -> Self:
        start = self.ChargePeriodStart
        if (
            start.utcoffset() != timedelta(0)
            or start.minute
            or start.second
            or start.microsecond
            or self.ChargePeriodEnd != start + HOUR
        ):
            raise ValueError("Expected one UTC clock hour")
        if self.x_Arrival < self.ChargePeriodEnd or PRICES[self.x_Pricing] != self.PricingCategory:
            raise ValueError("Invalid arrival or pricing category")
        if self.ConsumedUnit == "Pod-Hours" and self.x_Replicas != self.ConsumedQuantity:
            raise ValueError("Pod hours disagree with telemetry")
        return self


def encode(obj):
    return json.dumps(obj, separators=(",", ":"), sort_keys=True, allow_nan=False).encode()


def generate(seed=42):
    rng = random.Random(seed)
    events = []
    truth = {"corrupt": [], "incidents": []}

    def label(kind, resource, start, end):
        truth["incidents"].append(
            {
                "kind": kind,
                "resource": resource,
                "start": (START + start * HOUR).isoformat(),
                "end": (START + end * HOUR).isoformat(),
            }
        )

    # Costs are illustrative rate cards, not quotes from provider APIs.
    services = [
        "ml-inference",
        "checkout",
        "etl",
        "search",
        "gateway",
        "analytics",
        "workers",
        "queue",
        "reports",
        "ebs-data",
        "managed-disk",
        "archive",
        "recommendations",
    ]
    for h in range(42 * 24):
        start = START + h * HOUR
        end = start + HOUR
        for i, svc in enumerate(services):
            if i == 12 and h < 33 * 24:
                continue
            provider, region, price = PROVIDERS[i % 3]
            disk = i in (9, 10, 11)
            resource = svc + "-01"
            model = "On-Demand" if disk else list(PRICES)[(i // 3) % 3]
            scale = max(0, math.sin((start.hour - 6) * math.pi / 14)) if start.hour < 21 else 0
            replicas = 4 + round(
                scale * (7 if start.weekday() < 5 else 2) * rng.uniform(0.91, 1.09)
            )
            if i == 0 and 35 * 24 <= h < 35 * 24 + 7:
                replicas = 28
            if disk:
                price = [0.08, 0.095, 0.04][i - 9] / 730
                replicas = 0
            quantity = [2048, 1024, 512][i - 9] if disk else replicas
            discount = {
                "On-Demand": 1,
                "Reserved": 0.64,
                "Spot": 0.27 + 0.08 * math.sin(h / 6) + rng.uniform(0, 0.06),
            }[model]
            cost = round(quantity * price * discount, 6)
            cc = ["product", "data", "core"][i % 3]
            team, budget = {
                "product": ("growth", 15000),
                "data": ("insights", 13000),
                "core": ("platform", 14500),
            }[cc]
            if cc == "product" and h >= 24 * 28:
                team, budget = "commerce", 16000
            tags = {"cost_center": cc, "owner_team": team} if i != 12 else {}
            arrival = end + timedelta(minutes=rng.randint(1, 45))
            if i == 5 and 32 * 24 <= h < 33 * 24:
                arrival = end + timedelta(hours=rng.choice([24, 48, 72]))
            obj = dict(
                ProviderName=provider,
                ServiceName=svc,
                ResourceId=resource,
                RegionId=region,
                ChargePeriodStart=start.isoformat(),
                ChargePeriodEnd=end.isoformat(),
                ChargeCategory="Usage",
                BillingCurrency="USD",
                BilledCost=cost,
                EffectiveCost=cost,
                ListCost=round(quantity * price, 6),
                PricingCategory=PRICES[model],
                ConsumedQuantity=quantity,
                ConsumedUnit="GiB-Hours" if disk else "Pod-Hours",
                Tags=tags,
                x_EventId=f"{resource}:{h}",
                x_Pricing=model,
                x_Replicas=replicas,
                x_Attached=not (i in (9, 10) and h >= 28 * 24),
                x_Arrival=arrival.isoformat(),
                x_BudgetUSD=budget,
                x_Producer="billing-export",
            )
            events.append(obj)
            if i == 5 and 32 * 24 <= h < 33 * 24:
                events.append(obj.copy())
            if i == 1 and 31 * 24 <= h < 32 * 24:
                bad = obj.copy()
                bad["x_EventId"] += ":retry"
                if h % 3 == 0:
                    bad["BilledCost"] = -1
                elif h % 3 == 1:
                    del bad["ChargePeriodStart"]
                else:
                    bad["Tags"] = ["invalid"]
                events.append(bad)
                truth["corrupt"].append(bad["x_EventId"])
    label("hpa", "ml-inference-01", 35 * 24, 35 * 24 + 7)
    for name in ("ebs-data-01", "managed-disk-01"):
        label("orphan", name, 28 * 24, 42 * 24)
    label("tag_drift", "recommendations-01", 33 * 24, 42 * 24)
    label("schema", "billing-export", 31 * 24, 32 * 24)
    label("delivery", "billing-export", 32 * 24, 33 * 24)
    return sorted(events, key=lambda e: e["x_Arrival"]), truth
