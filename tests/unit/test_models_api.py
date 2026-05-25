"""Unit tests for the /api/v1/models endpoints."""

from __future__ import annotations

from httpx import AsyncClient


def _model_payload(**overrides) -> dict:
    base = {
        "name": "test-classifier",
        "version": "1.0.0",
        "framework": "sklearn",
        "description": "Test model",
        "metrics": {"accuracy": 0.92, "f1": 0.91},
        "parameters": {"n_estimators": 100},
        "tags": {"team": "ml"},
    }
    return {**base, **overrides}


class TestModelRegistration:
    async def test_register_model_returns_201(self, client: AsyncClient) -> None:
        response = await client.post("/api/v1/models", json=_model_payload())
        assert response.status_code == 201
        body = response.json()
        assert body["name"] == "test-classifier"
        assert body["status"] == "staging"
        assert "id" in body

    async def test_register_model_persists(self, client: AsyncClient) -> None:
        await client.post("/api/v1/models", json=_model_payload(name="persist-test"))
        response = await client.get("/api/v1/models")
        names = [m["name"] for m in response.json()]
        assert "persist-test" in names

    async def test_register_model_missing_required_field(self, client: AsyncClient) -> None:
        payload = _model_payload()
        del payload["framework"]
        response = await client.post("/api/v1/models", json=payload)
        assert response.status_code == 422


class TestModelRetrieval:
    async def test_get_model_by_id(self, client: AsyncClient) -> None:
        created = (await client.post("/api/v1/models", json=_model_payload())).json()
        response = await client.get(f"/api/v1/models/{created['id']}")
        assert response.status_code == 200
        assert response.json()["id"] == created["id"]

    async def test_get_model_not_found(self, client: AsyncClient) -> None:
        response = await client.get("/api/v1/models/nonexistent-id")
        assert response.status_code == 404

    async def test_list_models_filter_by_name(self, client: AsyncClient) -> None:
        await client.post("/api/v1/models", json=_model_payload(name="alpha-model"))
        await client.post("/api/v1/models", json=_model_payload(name="beta-model"))
        response = await client.get("/api/v1/models?name=alpha")
        results = response.json()
        assert all("alpha" in m["name"].lower() for m in results)


class TestModelPromotion:
    async def test_promote_to_production(self, client: AsyncClient) -> None:
        model = (await client.post("/api/v1/models", json=_model_payload())).json()
        response = await client.post(f"/api/v1/models/{model['id']}/promote")
        assert response.status_code == 200
        assert response.json()["status"] == "production"

    async def test_promote_archives_previous_production(self, client: AsyncClient) -> None:
        m1 = (await client.post("/api/v1/models", json=_model_payload(name="arch-test", version="1"))).json()
        m2 = (await client.post("/api/v1/models", json=_model_payload(name="arch-test", version="2"))).json()

        await client.post(f"/api/v1/models/{m1['id']}/promote")
        await client.post(f"/api/v1/models/{m2['id']}/promote")

        m1_updated = (await client.get(f"/api/v1/models/{m1['id']}")).json()
        assert m1_updated["status"] == "archived"


class TestModelUpdate:
    async def test_update_model_status(self, client: AsyncClient) -> None:
        model = (await client.post("/api/v1/models", json=_model_payload())).json()
        response = await client.patch(
            f"/api/v1/models/{model['id']}", json={"status": "archived"}
        )
        assert response.status_code == 200
        assert response.json()["status"] == "archived"

    async def test_delete_model(self, client: AsyncClient) -> None:
        model = (await client.post("/api/v1/models", json=_model_payload())).json()
        delete_resp = await client.delete(f"/api/v1/models/{model['id']}")
        assert delete_resp.status_code == 204
        get_resp = await client.get(f"/api/v1/models/{model['id']}")
        assert get_resp.status_code == 404
