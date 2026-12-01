import uvicorn

from nexus.telemetry import configure_logging


def main() -> None:
    configure_logging("api")
    uvicorn.run(
        "nexus.main:create_postgres_app",
        factory=True,
        host="0.0.0.0",
        port=8080,
        timeout_graceful_shutdown=20,
        access_log=False,
        log_config=None,
    )


if __name__ == "__main__":
    main()
