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
