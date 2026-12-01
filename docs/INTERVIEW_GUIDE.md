# NEXUS Technical Walkthrough

## Project overview

NEXUS is an asynchronous distributed task processing platform
that investigates transactional consistency, reliable message
delivery, independent service scaling and fault recovery.

PostgreSQL owns authoritative execution state. An SQS-compatible
queue distributes work to independent workers, and DynamoDB stores
eventually consistent execution history.

The implemented SHA-256 workload provides a deterministic
foundation for correctness and performance experiments.

## Why use a transactional outbox?

Directly writing to PostgreSQL and publishing to a queue introduces
a dual-write failure window.

A transactional outbox persists the job and dispatch intent in one
SQL transaction. A separate publisher transfers pending work to
the queue.

This preserves dispatch intent but does not eliminate duplicate
publication.

## How are duplicate deliveries handled?

Workers coordinate through PostgreSQL row locks and terminal-state
checks.

If a previously completed job is delivered again, its committed
result is preserved and the delivery can be acknowledged without
another committed execution.

Computation may still repeat after a crash before commit.

## Why use PostgreSQL and DynamoDB together?

PostgreSQL provides transactions for authoritative job state,
retry accounting and outbox records.

DynamoDB provides a separate execution-history read model keyed
by job and event identifiers.

The two stores are not synchronously committed together.
A persistent audit outbox bridges them.

## What happens when a worker crashes?

An uncommitted PostgreSQL transaction rolls back, releasing
its execution lock.

The unacknowledged queue message becomes available again
after its visibility timeout.

Another worker can process it.

Repeated local SIGKILL experiments observed recovery in
30.05 to 30.22 seconds, consistent with the configured
30-second visibility timeout.

## Why are execution leases deferred?

The current task is bounded, deterministic and side-effect-free.

Holding a database row lock during execution keeps the
transactional model straightforward.

Long-running tasks would require reconsidering transaction
duration, visibility renewal, execution leases and fencing.

## How are retries managed?

Classified computational failures consume a persistent
three-attempt budget.

The first two failures schedule retries after two and four
seconds respectively.

Broker receive counts are separate from computational attempts.
A delivery can reach the dead-letter queue while its SQL job
still has computational attempts remaining.

## What happens when DynamoDB is unavailable?

Execution state and audit outbox records remain in PostgreSQL.

SQL job completion can continue while audit publication is
unavailable, assuming the other dependencies remain healthy.

The audit publisher retries delivery after recovery.

Local fault experiments recovered a six-event audit backlog
in 3.46 to 4.54 seconds.

## Does NEXUS guarantee exactly-once processing?

No.

NEXUS assumes at-least-once delivery and protects committed
terminal results against repeated deliveries.

It does not guarantee that computation executes exactly once,
nor does it provide a general exactly-once mechanism for
external side effects.

## How did the system scale?

The benchmark-only CPU workload produced:

| Workers | Throughput |
|---:|---:|
| 1 | 38.8 jobs/s |
| 2 | 80.3 jobs/s |
| 4 | 143.8 jobs/s |
| 8 | 157.5 jobs/s |

The four-worker configuration achieved approximately 3.7x
the one-worker throughput.

Diminishing returns beyond four workers indicate that increasing
replicas alone does not eliminate shared resource and
coordination constraints.

Publisher scaling and connection-pool experiments investigated
additional possible bottlenecks.

## What optimization was implemented?

Controlled duplicate-delivery experiments exposed an additional
visibility interval for some already-terminal jobs.

The execution repository was changed to recognize committed
terminal state after a skipped claim.

Median duplicate drain time decreased from 60.77 seconds to
30.77 seconds across three trials per version.

Each trial verified 20 job results after injecting 40 additional
copies and observed zero dead letters.

## How would NEXUS map to AWS?

The proposed architecture uses:

- ECS Fargate for application and processing roles.
- ECR for container images.
- RDS PostgreSQL for transactional state.
- SQS for work delivery and dead-letter routing.
- DynamoDB for audit history.
- CloudWatch for logs and operational alarms.
- IAM task roles for scoped service permissions.

Terraform would provision infrastructure and define ownership
boundaries.

The current deployment is verified locally using Docker Compose
and service emulators. Live AWS deployment has not been tested,
and cloud-compatible configuration and infrastructure provisioning
remain future work.

## What would be required before production deployment?

- Authentication, authorization and rate limiting.
- Secure secret management and scoped IAM permissions.
- Cloud-compatible SDK configuration.
- Managed database backups and infrastructure redundancy.
- Longer steady-state load tests.
- Backlog alerts and operational dashboards.
- Explicit support for long-running tasks and external side effects.
- Defined service-level objectives and recovery procedures.

## Verification evidence

The Day 6 checkpoint recorded:

- 128 passing regression tests.
- 97% overall statement coverage.
- 90% processing runtime statement coverage.
- 66 performance benchmark trials.
- 19,800 verified benchmark job results.
- 39,600 verified audit outbox events.

These are local measurements, not production service guarantees.

## Further reading

- [Architecture](ARCHITECTURE.md)
- [Reliability](RELIABILITY.md)
- [Design decisions](DESIGN_DECISIONS.md)
- [Performance report](../benchmarks/REPORT.md)
- [AWS deployment evaluation](../infrastructure/AWS_DEPLOYMENT.md)
