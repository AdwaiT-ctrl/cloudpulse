import json

import httpx
import pytest

from cloudpulse import api, io


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
async def client():
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=api.app), base_url="http://test"
    ) as session:
        yield session


@pytest.mark.anyio
async def test_cold_start(tmp_path, monkeypatch, client):
    monkeypatch.setattr(io, "ROOT", tmp_path)
    assert (await client.get("/health")).json() == {"healthy": True, "ready": False}
    assert (await client.get("/v1/report")).status_code == 503
    (tmp_path / "published.json").write_text("{")
    assert (await client.get("/v1/report")).status_code == 503


@pytest.mark.anyio
async def test_routes(tmp_path, monkeypatch, client):
    monkeypatch.setattr(io, "ROOT", tmp_path)
    sample = {
        "generated_at": "2026-01-05",
        "daily": [{"team": "one", "spend": 1.11}, {"team": "one", "spend": 0.22}],
        "summary": {"forecast": 35},
        "incidents": [{"incident_id": "alpha"}],
        "quality": [],
        "landing": {},
        "rejections": [],
        "dbt_tests": 1,
    }
    io.atomic(tmp_path / "published.json", json.dumps(sample).encode())
    assert (await client.get("/health")).json()["ready"]
    assert (await client.get("/v1/costs")).json() == [{"group": "one", "usd": 1.33}]
    assert (await client.get("/v1/costs?group=wrong")).status_code == 422
    assert (await client.get("/v1/report")).json() == sample
    assert (await client.get("/v1/budget")).json() == sample["summary"]
    assert (await client.get("/v1/incidents")).json() == sample["incidents"]
    assert (await client.get("/v1/incidents/alpha")).json()["incident_id"] == "alpha"
    assert (await client.get("/v1/incidents/missing")).status_code == 404
    assert (await client.get("/v1/quality")).json()["dbt_tests"] == 1
    assert (await client.post("/v1/incidents")).status_code == 405
