"""The Coordinator's shared key and public API documentation."""

import pytest
from fastapi.testclient import TestClient

from coordinator.app import create_app
from coordinator.settings import load_settings


@pytest.mark.parametrize("headers", [{}, {"X-API-Key": "wrong-key"}])
def test_all_business_endpoints_require_the_key(monkeypatch, headers):
    monkeypatch.setenv("COORDINATOR_API_KEY", "configured-key")
    with TestClient(create_app()) as client:
        schema = client.get("/openapi.json").json()
        operations = [
            (method, path, operation)
            for path, methods in schema["paths"].items()
            for method, operation in methods.items()
        ]
        assert len(operations) == 14
        assert schema["components"]["securitySchemes"]["APIKeyHeader"] == {
            "type": "apiKey",
            "in": "header",
            "name": "X-API-Key",
        }
        for method, path, operation in operations:
            assert operation["security"] == [{"APIKeyHeader": []}]
            assert "401" in operation["responses"]
            url = path.format(provider_id="p1", job_id="j1", lease_id="l1")
            response = client.request(method, url, headers=headers)
            assert response.status_code == 401, (method, path)
            assert response.json()["error"]["code"] == "INVALID_API_KEY"

        assert client.get("/status", headers={"X-API-Key": "configured-key"}).status_code == 200
        assert client.get("/status", headers={"X-API-Key": "test-key"}).status_code == 401


def test_local_demo_key_and_openapi_contract(monkeypatch):
    monkeypatch.delenv("COORDINATOR_API_KEY", raising=False)
    with TestClient(create_app(), headers={"X-API-Key": "test-key"}) as client:
        assert client.get("/status").status_code == 200
        assert client.get("/docs").status_code == 200
        paths = client.get("/openapi.json").json()["paths"]
        offer_description = paths["/providers/{provider_id}/lease-offers"]["get"]["description"]
        assert "item in `offers`" in offer_description
        assert "`lease` and job `requirements`" in offer_description
        assert "`max_attempts` in its server configuration" in paths["/jobs"]["post"]["description"]

        job = {
            "required_vram_mb": 1024,
            "gpu_models": [],
            "required_runtime": "cuda12",
            "tier": "standard",
        }
        response = client.post("/jobs", json={**job, "max_attempts": 8})
        assert response.status_code == 422
        assert response.json()["error"]["code"] == "VALIDATION_ERROR"
        assert client.post("/jobs", json=job).status_code == 201


def test_empty_key_override_is_invalid(monkeypatch):
    monkeypatch.setenv("COORDINATOR_API_KEY", "")
    with pytest.raises(ValueError, match="api_key"):
        load_settings()
