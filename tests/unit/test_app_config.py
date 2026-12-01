import pytest

from nexus.main import create_app, create_postgres_app
from nexus.repositories.jobs import InMemoryJobRepository


def test_missing_database_configuration(monkeypatch):
    monkeypatch.delenv("NEXUS_DATABASE_URL", raising=False)

    with pytest.raises(RuntimeError, match="not configured"):
        create_postgres_app()


def test_conflicting_repository_configuration():
    with pytest.raises(ValueError, match="Specify either"):
        create_app(
            repository=InMemoryJobRepository(),
            database_url="postgresql+psycopg://unused",
        )


def test_compose_database_password_is_url_encoded(monkeypatch):
    from sqlalchemy.engine import make_url

    from nexus.db.session import configured_database_url

    monkeypatch.setenv("NEXUS_DB_HOST", "db")
    monkeypatch.setenv("NEXUS_DB_PASSWORD", "local@:/?#")
    monkeypatch.setenv("NEXUS_DB_NAME", "nexus_test")
    url = make_url(configured_database_url())
    assert (url.host, url.database, url.password) == ("db", "nexus_test", "local@:/?#")
