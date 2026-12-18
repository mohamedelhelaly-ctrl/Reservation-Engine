from fastapi.testclient import TestClient

from app.main import app


def test_health_ok_when_database_up():
    # Needs a real Postgres reachable at DATABASE_URL (docker compose up db).
    response = TestClient(app).get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}
