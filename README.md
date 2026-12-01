# NEXUS

**Reliable distributed task processing and asynchronous execution.**

[![NEXUS CI](https://github.com/LabibBD/nexus/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/LabibBD/nexus/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.12-blue)
![FastAPI](https://img.shields.io/badge/FastAPI-REST_API-009688)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-Transactional_State-4169E1)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED)
![Tests](https://img.shields.io/badge/Local_Tests-128_passed-success)
![Coverage](https://img.shields.io/badge/Local_Coverage-97%25-success)

NEXUS is a distributed asynchronous task processing platform
built to investigate reliable message delivery, transactional
consistency, horizontal scaling, fault recovery and infrastructure
performance.

The implemented workload is deterministic SHA-256 computation,
allowing infrastructure behavior to be measured independently of
complex application logic.

## Engineering highlights

- Transactional outbox for reliable asynchronous job dispatch.
- At-least-once message delivery with duplicate-safe committed results.
- PostgreSQL row locking and independently scalable worker replicas.
- Persistent retry scheduling and dead-letter reconciliation.
- Asynchronous DynamoDB audit history with idempotent event delivery.
- Structured JSON logging and Prometheus metrics.
- Reproducible Docker Compose deployment and CI workflows.
- Controlled performance benchmarks and real fault-injection tests.

## Architecture

```mermaid
flowchart LR
    C[Client] --> A[FastAPI]
    A --> P[(PostgreSQL)]
    P --> D[Dispatch Publisher]
    D --> Q[SQS-compatible Queue]
    Q --> W[Worker Replicas]
    W --> P
    Q --> L[Dead Letter Queue]
    P --> U[Audit Publisher]
    U --> B[(DynamoDB)]
```

PostgreSQL owns authoritative execution state. The queue handles
asynchronous delivery, while DynamoDB provides an eventually
consistent audit history.

See the [system architecture](docs/ARCHITECTURE.md) for transaction
boundaries, lifecycle diagrams and scaling constraints.

## Measured results

| Metric | Observed result |
|---|---:|
| Performance benchmark trials | 66 |
| Verified benchmark job results | 19,800 |
| Verified audit outbox events | 39,600 |
| Maximum worker replicas tested | 8 |
| CPU workload throughput, one worker | 38.8 jobs/s |
| CPU workload throughput, four workers | 143.8 jobs/s |
| Four-worker throughput improvement | 3.7x |
| Duplicate-delivery drain time | 60.77 to 30.77 s |
| Duplicate-drain time reduction | 49% |
| Worker crash recovery | 30.05 to 30.22 s |
| Audit backlog recovery, six events | 3.46 to 4.54 s |
| Local regression tests | 128 passed |
| Overall statement coverage | 97% |
| Processing runtime statement coverage | 90% |

These results were measured using isolated local infrastructure.
The CPU scaling experiment used a bounded benchmark-only workload.
The measurements do not establish production capacity or availability
guarantees.

Full methodology, raw measurements, figures and limitations:
[Performance Report](benchmarks/REPORT.md).

## Performance highlights

### Worker scaling

![Measured worker throughput](benchmarks/results/2026-12-01/figures/throughput.png)

The benchmark-only CPU workload achieved 3.7x higher throughput
with four workers than with one. Scaling gains diminished beyond
four workers under the tested single-host configuration.

### Publisher bottleneck analysis

![Publisher scaling experiments](benchmarks/results/2026-12-01/figures/publishers.png)

Independent publisher scaling experiments identified coordination
bottlenecks beyond worker computation. Results varied across
replicated trials, so conservative deployment defaults were retained.

See the [full performance report](benchmarks/REPORT.md) for
experimental conditions, latency distributions, resource utilization,
raw measurements and limitations.

## Local quickstart

Use Docker Engine with a recent Docker Compose that supports `up --wait`. The first build needs access to Docker Hub and PyPI. From a fresh clone:

```sh
docker compose up -d --build --wait
```

The API is at [http://localhost:8080/docs](http://localhost:8080/docs). The default local configuration starts two workers. Use `NEXUS_WORKER_REPLICAS=3 docker compose up -d --wait` to scale them, or pass `--scale worker=3`. Migrations, the queue and its dead-letter queue, and the audit table are initialized automatically.

The API and infrastructure host bindings use loopback. The local-only database password defaults to `nexus_local_dev`. An existing clone's `.env` password must continue to match its PostgreSQL volume. Changing the environment does not rotate an initialized database password. Set `NEXUS_API_PORT`, `NEXUS_POSTGRES_PORT`, `NEXUS_SQS_PORT`, or `NEXUS_DYNAMODB_PORT` to avoid host-port conflicts. Use a different Compose project name for isolated data volumes. When upgrading an existing in-memory ElasticMQ instance, allow its work and DLQ to drain or preserve their messages before recreating that service.

`docker compose stop` shuts down the applications and preserves all volumes. API liveness is at `/health`; PostgreSQL-backed readiness is at `/ready`. Runtime health checks follow recent successful work or polling.

### Submit your first job

```bash
curl -sS -X POST http://localhost:8080/api/v1/jobs \
  -H 'Content-Type: application/json' \
  -d '{"task_type":"sha256","input_text":"hello"}'
```

Copy the returned job UUID and retrieve its status:

```bash
curl -sS http://localhost:8080/api/v1/jobs/JOB_UUID
```

Once the job succeeds, its result should be:

```
2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824
```

See the [API reference](docs/API.md) for additional examples.

## Observability

Application logs are JSON. Use `docker compose logs api publisher worker audit-publisher` to inspect them. The API exposes `/metrics` on its usual port. Each processing container exposes an internal metrics endpoint on port 9100.

Start the optional local Prometheus service with `docker compose --profile monitoring up -d --wait`. The UI is at [http://localhost:9090](http://localhost:9090). Try `sum by (role, outcome) (rate(nexus_runtime_iterations_total[5m]))` to distinguish work, polling, retries, and errors. Worker iteration duration includes queue polling time.

## Development

Use Python 3.12 and see [AGENTS.md](AGENTS.md) for isolated test configuration. For a version-pinned Linux test environment, install `requirements/dev.txt` and then install the project with `python -m pip install --no-deps --no-build-isolation -e .`. For host-only integration services, start `db sqs dynamodb` explicitly. [GitHub Actions](.github/workflows/ci.yml) documents the isolated database setup and executes lint, unit, integration, coverage, and image verification jobs. For the full container pipeline, `python scripts/verify_compose.py --workers 2` submits jobs through the running API and checks their results and audit history. Use an isolated project name starting with `nexus-test-` for the optional `--exercise-audit-recovery` scenario, which temporarily stops that project's DynamoDB. Add `--exercise-queue-recovery` to recreate its broker with work waiting.

## Performance evaluation

The [Day 6 report](benchmarks/REPORT.md) includes the worker and publisher scaling results, connection-pool controls, raw data, performance figures, and fault recovery measurements. The [benchmark guide](benchmarks/README.md) documents the isolated Docker Compose experiments.

See [development status](docs/DEVELOPMENT_STATUS.md) for milestones, measured results, and limitations, and the [AWS deployment evaluation](infrastructure/AWS_DEPLOYMENT.md) for the proposed Terraform architecture.

## Technical documentation

| Document | Description |
|---|---|
| [Architecture](docs/ARCHITECTURE.md) | Components, transactions and execution lifecycle |
| [API reference](docs/API.md) | Endpoints, validation and request examples |
| [Reliability](docs/RELIABILITY.md) | Failure handling, guarantees and limitations |
| [Design decisions](docs/DESIGN_DECISIONS.md) | Architectural trade-offs and alternatives |
| [Technical walkthrough](docs/INTERVIEW_GUIDE.md) | Architecture questions and engineering trade-offs |
| [Performance report](benchmarks/REPORT.md) | Controlled benchmarks and fault experiments |
| [Benchmark guide](benchmarks/README.md) | Reproducing the experiments |
| [Development status](docs/DEVELOPMENT_STATUS.md) | Engineering milestones and verification history |
| [AWS deployment evaluation](infrastructure/AWS_DEPLOYMENT.md) | Proposed managed cloud architecture |

## Technology stack

- **Application:** Python, FastAPI, Pydantic
- **Persistence:** PostgreSQL, SQLAlchemy, Alembic
- **Messaging:** SQS-compatible ElasticMQ, Boto3
- **Audit storage:** DynamoDB Local
- **Infrastructure:** Docker, Docker Compose
- **Observability:** Prometheus, structured JSON logs
- **Quality:** pytest, Coverage.py, Ruff, GitHub Actions

## Deployment status and limitations

The complete local Docker Compose deployment has been verified.

The proposed AWS architecture uses ECS Fargate, RDS PostgreSQL,
SQS, DynamoDB and CloudWatch. Live AWS resources have not been
provisioned or tested.

NEXUS is an engineering demonstration, not a production-hosted
service. It does not currently implement production authentication,
multi-host redundancy or general exactly-once computation.
