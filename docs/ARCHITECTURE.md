# NEXUS System Architecture

## Overview

NEXUS is a distributed asynchronous task processing platform
designed to demonstrate reliable job execution, transactional
messaging, horizontal worker scaling, fault recovery, and
observable service operation.

The implemented workload is SHA-256 hashing of UTF-8 text.
Its bounded and deterministic nature allows the system to
evaluate infrastructure behavior independently of complex
application logic.

## System architecture

```mermaid
flowchart LR
    Client[HTTP Client] --> API[FastAPI]
    API --> PG[(PostgreSQL)]
    PG --> DP[Dispatch Publisher]
    DP --> SQS[SQS / ElasticMQ]
    SQS --> W[Worker Replicas]
    W --> PG
    SQS --> DLQ[Dead Letter Queue]
    PG --> AP[Audit Publisher]
    AP --> DDB[(DynamoDB)]
    API -. Metrics .-> PROM[Prometheus]
    DP -. Metrics .-> PROM
    W -. Metrics .-> PROM
    AP -. Metrics .-> PROM
```

## Component responsibilities

| Component | Responsibility |
|---|---|
| FastAPI | Request validation, job submission, status retrieval and pagination |
| PostgreSQL | Authoritative job state, results, retry eligibility and transactional outboxes |
| Dispatch publisher | Publish pending job identifiers to the message broker |
| ElasticMQ | Local SQS-compatible asynchronous message delivery |
| Workers | Execute jobs, enforce state transitions and acknowledge deliveries |
| Dead-letter queue | Isolate repeatedly unacknowledged deliveries |
| Audit publisher | Transfer committed execution events to DynamoDB |
| DynamoDB | Eventually consistent execution history |
| Prometheus | Operational metrics collection |
| Alembic | Database schema migration |

## Job execution lifecycle

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API
    participant P as PostgreSQL
    participant D as Dispatch Publisher
    participant Q as Queue
    participant W as Worker
    participant U as Audit Publisher
    participant B as DynamoDB

    C->>A: POST /api/v1/jobs
    A->>P: Insert job and dispatch outbox atomically
    P-->>A: Commit
    A-->>C: HTTP 201
    D->>P: Lock unpublished outbox row
    D->>Q: Publish job identifier
    D->>P: Mark published and commit
    Q->>W: Deliver job identifier
    W->>P: Claim job under row lock
    Note over W,P: Execute bounded SHA-256 task
    W->>P: Commit result and audit events
    W->>Q: Acknowledge delivery
    U->>P: Lock undelivered audit event
    U->>B: Conditional event write
    U->>P: Mark delivered and commit
    C->>A: GET /api/v1/jobs/id
    A->>P: Retrieve authoritative state
    A-->>C: Job result
```

The sequence illustrates the successful execution path.
Retries, duplicate deliveries and infrastructure failures
are handled separately.

## Job state model

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> running
    running --> succeeded
    running --> failed
    running --> pending: Retryable failure
    succeeded --> [*]
    failed --> [*]
```

Running is part of the execution state model. Because execution
occurs inside a database transaction, an external reader is
not guaranteed to observe an intermediate running state.

Terminal states are protected from duplicate execution commits.

## Transaction boundaries

### Submission

Job creation and the dispatch outbox entry are committed in a
single PostgreSQL transaction.

### Dispatch

The publisher selects an unpublished outbox row using
FOR UPDATE SKIP LOCKED. It sends the job identifier and then
marks the row as published.

The queue operation and SQL transaction are not distributed
atomic operations. Duplicate publication is therefore possible.

### Execution

The worker receives a job identifier and delegates execution to
the PostgreSQL execution repository. Job state, attempt accounting
and audit outbox writes are coordinated through the SQL transaction.

Terminal-state checks prevent repeated committed results.

### Audit publication

The audit publisher selects undelivered events using
FOR UPDATE SKIP LOCKED. It writes the event to DynamoDB before
marking the SQL outbox entry delivered.

Stable event identifiers support idempotent audit delivery.

## Scaling model

Workers, dispatch publishers and audit publishers are separate
processing roles that can be replicated independently.

Database locks coordinate concurrent processing. Horizontal
scaling is constrained by database connection capacity,
transaction duration, queue behavior and publisher throughput.

See the measured results in [Performance Report](../benchmarks/REPORT.md).

## Deployment boundaries

Docker Compose is the implemented and locally verified deployment.

The proposed AWS architecture maps the application onto ECS,
RDS PostgreSQL, SQS and DynamoDB. It has not been deployed or
validated against live AWS services.

See [AWS Deployment Evaluation](../infrastructure/AWS_DEPLOYMENT.md).

## System limitations

- Single-host deployment without infrastructure redundancy.
- At-least-once delivery rather than exactly-once computation.
- Bounded, deterministic and side-effect-free workload.
- Eventually consistent audit history.
- No production authentication or authorization layer.
- No live AWS deployment verification.
