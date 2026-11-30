"""The Coordinator's public API contract."""

from fastapi.testclient import TestClient

from coordinator.app import create_app


def test_openapi_contract():
    with TestClient(create_app()) as client:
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
