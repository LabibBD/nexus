from fastapi import FastAPI


def create_app() -> FastAPI:
    app = FastAPI(
        title="NEXUS",
        description="Distributed Task Processing Platform",
        version="0.1.0",
    )

    @app.get("/health", tags=["System"])
    def health_check() -> dict[str, str]:
        return {
            "status": "ok",
            "service": "nexus",
        }

    return app


app = create_app()
