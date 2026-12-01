import os

from sqlalchemy import create_engine
from sqlalchemy.engine import URL, Engine
from sqlalchemy.orm import Session, sessionmaker


def configured_database_url() -> str | None:
    if url := os.environ.get("NEXUS_DATABASE_URL"):
        return url
    if host := os.environ.get("NEXUS_DB_HOST"):
        return URL.create(
            "postgresql+psycopg",
            username="nexus",
            password=os.environ["NEXUS_DB_PASSWORD"],
            host=host,
            database=os.environ.get("NEXUS_DB_NAME", "nexus"),
        ).render_as_string(hide_password=False)
    return None


def build_engine(database_url: str) -> Engine:
    return create_engine(
        database_url,
        pool_pre_ping=True,
        hide_parameters=True,
        pool_size=5,
        max_overflow=10,
        pool_timeout=30,
        connect_args={"connect_timeout": 5},
    )


def build_session_factory(
    engine: Engine,
) -> sessionmaker[Session]:
    return sessionmaker(
        bind=engine,
        expire_on_commit=False,
    )
