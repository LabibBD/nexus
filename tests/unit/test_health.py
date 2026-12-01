from fastapi.testclient import TestClient

from nexus.main import create_app


def test_health_check() -> None:
    with TestClient(create_app()) as client:
        response = client.get("/health")

    assert response.status_code == 200
    assert response.json() == {
        "status": "ok",
        "service": "nexus",
    }


def test_database_readiness_fails_independently_of_liveness(monkeypatch):
    from unittest.mock import MagicMock

    from sqlalchemy.exc import OperationalError

    from nexus import main

    engine = MagicMock()
    monkeypatch.setattr(main, "build_engine", lambda url: engine)
    with TestClient(create_app(database_url="postgresql+psycopg://unused")) as client:
        assert client.get("/ready").json() == {"status": "ready"}
        engine.connect.side_effect = OperationalError(None, None, OSError("offline"))
        assert client.get("/ready").status_code == 503
        assert client.get("/health").status_code == 200

    engine.dispose.assert_called_once()
