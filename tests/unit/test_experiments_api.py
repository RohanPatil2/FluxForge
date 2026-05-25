"""Unit tests for the /api/v1/experiments endpoints."""

from __future__ import annotations

from httpx import AsyncClient


def _exp_payload(**overrides) -> dict:
    base = {
        "name": "test-experiment",
        "description": "A test experiment",
        "params": {"learning_rate": 0.01, "epochs": 50},
        "tags": {"framework": "sklearn"},
    }
    return {**base, **overrides}


class TestExperimentLifecycle:
    async def test_create_experiment(self, client: AsyncClient) -> None:
        response = await client.post("/api/v1/experiments", json=_exp_payload())
        assert response.status_code == 201
        body = response.json()
        assert body["name"] == "test-experiment"
        assert body["status"] == "running"
        assert body["start_time"] is not None

    async def test_list_experiments(self, client: AsyncClient) -> None:
        await client.post("/api/v1/experiments", json=_exp_payload(name="exp-a"))
        await client.post("/api/v1/experiments", json=_exp_payload(name="exp-b"))
        response = await client.get("/api/v1/experiments")
        assert response.status_code == 200
        assert len(response.json()) >= 2

    async def test_get_experiment_by_id(self, client: AsyncClient) -> None:
        created = (await client.post("/api/v1/experiments", json=_exp_payload())).json()
        response = await client.get(f"/api/v1/experiments/{created['id']}")
        assert response.status_code == 200
        assert response.json()["id"] == created["id"]

    async def test_get_experiment_not_found(self, client: AsyncClient) -> None:
        response = await client.get("/api/v1/experiments/does-not-exist")
        assert response.status_code == 404


class TestMetricsLogging:
    async def test_log_metrics_merges_correctly(self, client: AsyncClient) -> None:
        exp = (await client.post("/api/v1/experiments", json=_exp_payload())).json()

        await client.post(
            f"/api/v1/experiments/{exp['id']}/metrics",
            json={"metrics": {"accuracy": 0.88, "loss": 0.31}},
        )
        response = await client.post(
            f"/api/v1/experiments/{exp['id']}/metrics",
            json={"metrics": {"f1": 0.87}},
        )
        assert response.status_code == 200
        metrics = response.json()["metrics"]
        assert metrics["accuracy"] == 0.88
        assert metrics["f1"] == 0.87

    async def test_log_metrics_to_missing_experiment(self, client: AsyncClient) -> None:
        response = await client.post(
            "/api/v1/experiments/missing/metrics",
            json={"metrics": {"accuracy": 0.9}},
        )
        assert response.status_code == 404


class TestExperimentCompletion:
    async def test_complete_experiment_sets_end_time(self, client: AsyncClient) -> None:
        exp = (await client.post("/api/v1/experiments", json=_exp_payload())).json()
        response = await client.post(f"/api/v1/experiments/{exp['id']}/complete")
        assert response.status_code == 200
        body = response.json()
        assert body["status"] == "completed"
        assert body["end_time"] is not None

    async def test_fail_experiment(self, client: AsyncClient) -> None:
        exp = (await client.post("/api/v1/experiments", json=_exp_payload())).json()
        response = await client.post(f"/api/v1/experiments/{exp['id']}/fail")
        assert response.status_code == 200
        assert response.json()["status"] == "failed"

    async def test_filter_by_status(self, client: AsyncClient) -> None:
        exp = (await client.post("/api/v1/experiments", json=_exp_payload())).json()
        await client.post(f"/api/v1/experiments/{exp['id']}/complete")

        response = await client.get("/api/v1/experiments?status=completed")
        statuses = [e["status"] for e in response.json()]
        assert all(s == "completed" for s in statuses)
