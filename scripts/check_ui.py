"""Real Streamlit reruns against the running FastAPI release."""

import json

import httpx
from streamlit.testing.v1 import AppTest

with httpx.Client(base_url="http://api:8000", timeout=10, trust_env=False) as http:

    def get(path):
        resp = http.get(path)
        resp.raise_for_status()
        return resp.json()

    assert get("/health")["ready"]
    incidents = get("/v1/incidents")
    assert len(incidents) == 6
    app = AppTest.from_file("src/cloudpulse/dashboard.py", default_timeout=25).run()
    assert not app.exception and len(app.metric) == 9
    for label in app.segmented_control[0].options:
        app.segmented_control[0].set_value(label).run()
        assert not app.exception
        data = app.dataframe[0].value
        expected = get("/v1/costs?group=" + label.lower())
        assert len(data) == len(expected)
        assert abs(data.spend.sum() - sum(r["usd"] for r in expected)) < 0.00001
    assert len(app.radio[0].options) == len(incidents)
    for i, row in enumerate(incidents):
        app.radio[0].set_value(app.radio[0].options[i]).run()
        assert not app.exception
        assert get("/v1/incidents/" + row["incident_id"]) == row
        assert app.code[0].value == row["kubernetes_diff"].strip()
        assert json.loads(app.code[1].value) == row["slack"]
        assert len(app.get("download_button")) == 2
    assert sum(r["events"] for r in get("/v1/quality")["rejections"]) == 24
    print("Checked 4 cost segments, 6 incident payloads, API health and quarantine counts.")
