FROM python:3.12.16-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONNOUSERSITE=1 PIP_NO_CACHE_DIR=1
WORKDIR /app
COPY requirements/runtime.txt /tmp/runtime.txt
RUN python -m pip install --no-deps --only-binary=:all: -r /tmp/runtime.txt
COPY pyproject.toml README.md alembic.ini ./
COPY migrations/ migrations/
COPY src/ src/
RUN python -m pip install --no-deps --no-build-isolation . && python -m pip check
USER 10001:10001
EXPOSE 8080
CMD ["python", "-m", "uvicorn", "nexus.main:create_postgres_app", "--factory", "--host", "0.0.0.0", "--port", "8080", "--timeout-graceful-shutdown", "20"]
