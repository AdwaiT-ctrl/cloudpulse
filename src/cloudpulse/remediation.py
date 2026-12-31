"""Generate review-only patches against checked-in Kubernetes resource definitions."""

import difflib
import hashlib
import json
import re
from pathlib import Path

import yaml


def patch(kind, resource, cap, owners):
    if not re.fullmatch("[a-z0-9-]+", resource):
        raise ValueError("Unsafe resource name")
    path = Path("infra") / (resource + ".yaml")
    original = path.read_text()
    obj = yaml.safe_load(original)
    if obj["metadata"]["name"] != resource:
        raise ValueError("Manifest does not match resource")
    target = "b/" + str(path)
    header = f"diff --git a/{path} b/{path}\n"
    if kind == "orphan":
        if obj["kind"] != "PersistentVolumeClaim":
            raise ValueError("Only unused claims can be removed")
        target = "/dev/null"
        header += "deleted file mode 100644\n"
        changed = ""
        safety = "Require owner sign-off, verify no mounts or consumers, snapshot and test restore, then check the reclaim policy before removing this claim."
    elif kind == "hpa":
        current = obj["spec"]["maxReplicas"]
        if not obj["spec"]["minReplicas"] <= cap < current:
            raise ValueError("Invalid replica cap")
        changed = original.replace(f"maxReplicas: {current}", f"maxReplicas: {cap}")
        safety = "Load-test the cap against peak traffic and verify latency and queue depth before rollout."
    elif kind == "tag_drift":
        center = obj["metadata"]["annotations"]["billing.cloudpulse.local/center"]
        owner = owners[center]
        changed = original.replace(
            "      labels:\n",
            f"      labels:\n        cost_center: {center}\n        owner_team: {owner}\n",
        )
        safety = "Verify the current cost center with the service owner and inspect the next billing export."
    elif kind == "schema":
        changed = original.replace(
            'VALIDATE_BEFORE_SEND: "false"', 'VALIDATE_BEFORE_SEND: "true"'
        ).replace("INVALID_RECORD_POLICY: forward", "INVALID_RECORD_POLICY: quarantine")
        safety = (
            "Canary producer validation and replay corrected records with their original event IDs."
        )
    elif kind == "delivery":
        changed = original.replace(
            'ENABLE_IDEMPOTENCE: "false"', 'ENABLE_IDEMPOTENCE: "true"'
        ).replace('MAX_LATENESS_HOURS: "12"', 'MAX_LATENESS_HOURS: "72"')
        safety = "Restart exporters in stages. Reconcile replay offsets and prior-day totals before closing."
    else:
        raise ValueError("Unrecognized incident")
    if original == changed or (changed and not yaml.safe_load(changed)):
        raise ValueError("Invalid patch")
    return header + "".join(
        difflib.unified_diff(
            original.splitlines(True),
            changed.splitlines(True),
            fromfile="a/" + str(path),
            tofile=target,
        )
    ), safety


def incident(kind, resource, service, team, start, end, explanation, savings, owners, cap=0):
    diff, guard = patch(kind, resource, cap, owners)
    identifier = hashlib.sha256(f"{kind}/{resource}/{start.isoformat()}".encode()).hexdigest()[:16]
    monthly = round(float(savings), 2)
    title = f"{service} · {resource} · {team}"
    period = f"{start.isoformat()} to {end.isoformat()} UTC"
    alert = {
        "text": title + " — " + explanation,
        "blocks": [
            {"type": "header", "text": {"type": "plain_text", "text": title}},
            {
                "type": "section",
                "text": {
                    "type": "plain_text",
                    "text": period
                    + "\n"
                    + explanation
                    + f"\nEstimated monthly savings: ${monthly:,.2f}",
                },
            },
            {"type": "section", "text": {"type": "plain_text", "text": guard}},
            {
                "type": "context",
                "elements": [{"type": "plain_text", "text": "CloudPulse · " + identifier}],
            },
        ],
    }
    return {
        "incident_id": identifier,
        "kind": kind,
        "resource_id": resource,
        "service": service,
        "team": team,
        "window_start": start,
        "window_end": end,
        "root_cause": explanation,
        "monthly_savings_usd": monthly,
        "review": guard,
        "kubernetes_diff": diff,
        "slack_json": json.dumps(alert, ensure_ascii=False),
    }
