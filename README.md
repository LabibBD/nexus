# NEXUS

NEXUS is a distributed SHA-256 task processor. FastAPI submits jobs to PostgreSQL, a transactional outbox publishes work to an SQS-compatible queue, workers commit results, and a separate audit publisher delivers execution history to DynamoDB.

## Local quickstart

Use Docker Engine with a recent Docker Compose that supports `up --wait`. The first build needs access to Docker Hub and PyPI. From a fresh clone:

```sh
docker compose up -d --build --wait
```

The API is at [http://localhost:8080/docs](http://localhost:8080/docs). The default local configuration starts two workers. Use `NEXUS_WORKER_REPLICAS=3 docker compose up -d --wait` to scale them, or pass `--scale worker=3`. Migrations, the queue and its dead-letter queue, and the audit table are initialized automatically.

The API and infrastructure host bindings use loopback. The local-only database password defaults to `nexus_local_dev`. An existing clone's `.env` password must continue to match its PostgreSQL volume. Changing the environment does not rotate an initialized database password. Set `NEXUS_API_PORT`, `NEXUS_POSTGRES_PORT`, `NEXUS_SQS_PORT`, or `NEXUS_DYNAMODB_PORT` to avoid host-port conflicts. Use a different Compose project name for isolated data volumes. When upgrading an existing in-memory ElasticMQ instance, allow its work and DLQ to drain or preserve their messages before recreating that service.

`docker compose stop` shuts down the applications and preserves all volumes. API liveness is at `/health`; PostgreSQL-backed readiness is at `/ready`. Runtime health checks follow recent successful work or polling.

## Observability

Application logs are JSON. Use `docker compose logs api publisher worker audit-publisher` to inspect them. The API exposes `/metrics` on its usual port. Each processing container exposes an internal metrics endpoint on port 9100.

Start the optional local Prometheus service with `docker compose --profile monitoring up -d --wait`. The UI is at [http://localhost:9090](http://localhost:9090). Try `sum by (role, outcome) (rate(nexus_runtime_iterations_total[5m]))` to distinguish work, polling, retries, and errors. Worker iteration duration includes queue polling time.

## Development

Use Python 3.12 and see [AGENTS.md](AGENTS.md) for isolated test configuration. For a version-pinned Linux test environment, install `requirements/dev.txt` and then install the project with `python -m pip install --no-deps --no-build-isolation -e .`. For host-only integration services, start `db sqs dynamodb` explicitly. [GitHub Actions](.github/workflows/ci.yml) documents the isolated database setup and executes lint, unit, integration, coverage, and image verification jobs. For the full container pipeline, `python scripts/verify_compose.py --workers 2` submits jobs through the running API and checks their results and audit history. Use an isolated project name starting with `nexus-test-` for the optional `--exercise-audit-recovery` scenario, which temporarily stops that project's DynamoDB. Add `--exercise-queue-recovery` to recreate its broker with work waiting.

## Performance evaluation

The [Day 6 report](benchmarks/REPORT.md) includes the worker and publisher scaling results, connection-pool controls, raw data, performance figures, and fault recovery measurements. The [benchmark guide](benchmarks/README.md) documents the isolated Docker Compose experiments.

See [development status](docs/DEVELOPMENT_STATUS.md) for milestones, measured results, and limitations, and the [AWS deployment evaluation](infrastructure/AWS_DEPLOYMENT.md) for the proposed Terraform architecture.
