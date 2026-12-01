# Engineering Design Decisions

## ADR-001: PostgreSQL as the authoritative state store

**Status:** Implemented

PostgreSQL owns job state, retry eligibility, attempt accounting,
execution results and transactional outbox records.

Relational transactions provide explicit consistency boundaries
for job submission and execution.

Trade-off: database throughput, lock contention and connection
capacity constrain horizontal scaling.

## ADR-002: Transactional outbox instead of direct dual writes

**Status:** Implemented

Persist job creation and dispatch intent atomically.

A separate publisher transfers the dispatch intent to the broker.

This avoids losing dispatch intent between independent database
and queue operations.

Trade-off: additional database writes, polling overhead and
possible duplicate publication.

## ADR-003: At-least-once delivery with terminal-state protection

**Status:** Implemented

Use SQL row locks and terminal-state checks to protect committed
results from repeated queue deliveries.

The system does not attempt to provide exactly-once computation
across independent infrastructure components.

Trade-off: computation may repeat after a crash before commit.

## ADR-004: Separate computational retries from broker receives

**Status:** Implemented

Store computational attempt counts and retry eligibility in
PostgreSQL.

Use broker visibility scheduling and dead-letter routing for
message delivery management.

Trade-off: two retry mechanisms must be understood and monitored.

A message can reach the dead-letter queue before its computational
retry budget is exhausted.

## ADR-005: Defer execution leases

**Status:** Deferred

The current workload is bounded, deterministic and side-effect-free.

Holding a PostgreSQL row lock through execution provides a
straightforward transaction boundary.

Execution leases would introduce additional heartbeat, expiry
and fencing requirements.

Reconsider this decision when supporting long-running tasks,
external side effects or workloads that make long database
transactions impractical.

## ADR-006: Separate audit publication from execution

**Status:** Implemented

Commit execution state and audit outbox events atomically in SQL.

Publish execution history asynchronously to DynamoDB.

This separates authoritative execution state from the audit read
model and allows SQL execution to continue during audit-store outages.

Trade-off: audit history is eventually consistent.

## ADR-007: Independently scalable processing roles

**Status:** Implemented

Separate the API, dispatch publisher, worker and audit publisher
into distinct runtime roles.

Use the same application image with different entry points.

This allows independent replica counts and simplifies image
management.

Trade-off: additional operational coordination, health monitoring
and database connection budgeting.

## ADR-008: Keep worker and publisher defaults conservative

**Status:** Implemented

Day 6 experiments demonstrated throughput improvements from
additional workers and publishers under selected workloads.

However, scaling benefits varied with workload, connection-pool
configuration and processing-stage bottlenecks.

Retain conservative defaults rather than treating a single
benchmark configuration as universally optimal.

## ADR-009: Reduce terminal duplicate acknowledgement delays

**Status:** Implemented

Benchmarking identified an additional queue visibility interval
for some deliveries associated with already-terminal jobs.

Recognizing committed terminal state following a skipped claim
reduced median duplicate drain time from 60.77 to 30.77 seconds
in the measured experiment.

Trade-off: additional database inspection in the skipped-claim
path.

## ADR-010: Structured logs and bounded metric labels

**Status:** Implemented

Expose structured logs and Prometheus metrics for API and runtime
behavior.

Keep job identifiers in logs rather than metric labels to avoid
unbounded metric cardinality.

Trade-off: per-job diagnosis requires log correlation instead of
individual Prometheus time series.

## ADR-011: Validate locally before provisioning cloud infrastructure

**Status:** Implemented local deployment; AWS deployment deferred

Use Docker Compose, PostgreSQL, ElasticMQ and DynamoDB Local to
verify architecture, concurrency and failure behavior without
requiring paid cloud resources.

A proposed AWS deployment uses ECS Fargate, RDS PostgreSQL,
SQS, DynamoDB and CloudWatch.

Trade-off: local emulators cannot establish production AWS IAM,
networking, service quotas or managed-service behavior.

See [AWS Deployment Evaluation](../infrastructure/AWS_DEPLOYMENT.md).

## ADR-012: Benchmark with reproducible and bounded workloads

**Status:** Implemented

Use deterministic hashing to isolate infrastructure coordination
costs and controlled CPU work.

Retain raw measurements, correctness checks and environmental
limitations alongside summary figures.

Trade-off: the results characterize the tested synthetic workload
and single-host configuration, not general production capacity.
