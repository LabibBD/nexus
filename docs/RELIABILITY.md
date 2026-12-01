# Reliability and Failure Semantics

## Delivery model

NEXUS assumes at-least-once message delivery.

Messages may be delivered repeatedly because of worker failures,
visibility timeout expiry, ambiguous publication outcomes or
acknowledgement failures.

PostgreSQL is the authoritative source of job state. Queue messages
identify work but do not independently determine execution state.

NEXUS protects committed terminal results from duplicate deliveries.
It does not guarantee exactly-once computation.

## Failure scenarios

| Failure | Recovery mechanism | Limitation |
|---|---|---|
| API failure during submission | Atomic SQL transaction | Client may not know whether submission committed |
| Dispatch publisher interruption | Persisted dispatch outbox | Duplicate publication is possible |
| Worker termination before commit | Transaction rollback and queue redelivery | Computation may repeat |
| Worker termination after commit | Terminal-state detection on redelivery | Acknowledgement may be delayed |
| Duplicate delivery | SQL row locking and terminal-state checks | Contention can delay acknowledgement |
| Retryable task failure | Persisted attempt count and retry timestamp | Three committed computational attempts |
| Malformed queue message | Broker redrive to dead-letter queue | Operator investigation required |
| DynamoDB outage | Persisted audit outbox and subsequent replay | Audit history temporarily lags |
| Ambiguous audit write | Stable event ID and conditional write | SQL delivery marker may need retry |
| Host or storage failure | Local persistent volumes | No infrastructure redundancy |

## Transactional outbox

Writing a job to PostgreSQL and publishing a queue message directly
would introduce a dual-write consistency problem.

NEXUS instead commits the job and its dispatch outbox record in the
same database transaction.

An independent publisher locks unpublished records with
FOR UPDATE SKIP LOCKED, publishes their job identifiers and marks
them as published.

A successful queue send followed by a failed SQL commit may result
in repeated publication. The worker must therefore handle duplicates.

## Worker crash recovery

Workers execute bounded tasks while holding a PostgreSQL row lock.

If a worker terminates before committing its transaction, the database
rolls back the uncommitted execution state. After queue visibility
expires, another worker can receive the original delivery.

If execution already committed, terminal-state detection prevents
another committed result.

This protects database consistency but cannot prevent repeated
computation before a successful commit.

## Retry policy

Classified computational failures consume the persisted attempt budget.

| Failed attempt | Behavior |
|---|---|
| First | Retry after two seconds |
| Second | Retry after four seconds |
| Third | Transition to failed |

Unexpected infrastructure or execution exceptions roll back the
transaction rather than consuming a committed computational attempt.

Queue receive counts and computational attempts are separate concepts.

The source queue has a default visibility timeout of 30 seconds and
a redrive threshold of eight receives. Infrastructure failures and
contention can consume queue receives without consuming the
computational attempt budget.

## Dead-letter reconciliation

NEXUS provides an operator-controlled reconciliation command:

    python -m nexus.runtime reconcile-dlq --limit 10

The default operation previews available deliveries.

To apply reconciliation:

    python -m nexus.runtime reconcile-dlq --limit 10 --apply

Pending jobs can be replayed without resetting their SQL state
or computational attempt budget.

Stale terminal deliveries can be acknowledged. Malformed messages,
missing jobs and persisted running jobs remain available for
investigation.

Replay is bounded and is not an automated guarantee of job completion.

## Audit consistency

Execution state and audit outbox records are committed together
in PostgreSQL.

The audit publisher transfers events to DynamoDB using stable event
identifiers and conditional writes.

A repeated delivery of an existing audit event does not create
an additional history entry for the same event identifier.

Audit history is eventually consistent with PostgreSQL.

DynamoDB unavailability can delay audit visibility without preventing
successful SQL job completion while the remaining dependencies
are available.

## Verified fault experiments

| Experiment | Observed result |
|---|---|
| Worker SIGKILL | Recovery in 30.05 to 30.22 seconds |
| DynamoDB outage | Six audit events recovered in 3.46 to 4.54 seconds |
| Duplicate delivery | Median drain reduced from 60.77 to 30.77 seconds |
| Duplicate experiment correctness | Correct job results and zero dead letters |
| Broker recreation | Queued jobs retained and subsequently processed |
| Audit publisher cold start | Recovery after DynamoDB becomes available |

These are measured local experiments, not production service-level
guarantees.

See [Performance Report](../benchmarks/REPORT.md) and
[Development Status](DEVELOPMENT_STATUS.md) for experimental
conditions and limitations.

## Remaining limitations

- No multi-host infrastructure redundancy.
- No guarantee against repeated computation.
- No general solution for external task side effects.
- No execution lease or heartbeat-based task fencing.
- Long-running transactions may hold locks and exhaust queue receives.
- Audit history may be delayed during infrastructure outages.
- No production availability or durability SLA.
- Live AWS fault behavior has not been validated.
