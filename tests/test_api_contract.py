"""The Coordinator's public API contract."""

from fastapi.testclient import TestClient

from coordinator.app import create_app


def test_job_submission_rejects_client_attempt_limit():
    with TestClient(create_app()) as client:
        assert client.get("/status").status_code == 200
        assert client.get("/docs").status_code == 200
        assert client.get("/openapi.json").status_code == 200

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
