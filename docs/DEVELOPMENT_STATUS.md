# NEXUS development status

## Verified handover baseline

The handover was verified on `main` at `9a00ab8` (18 commits) with Python 3.12.16 in the `nexus` Conda environment. All 91 tests passed against local PostgreSQL, ElasticMQ and DynamoDB Local with 88% statement coverage. Alembic reported `0004 (head)` and no pending schema operations. Ruff and `pip check` passed.

The earlier five-process demonstration and container recreation experiment are historical results. The baseline run exercised the service adapters and transactional paths, with 0% coverage for the process entry point.

## Architecture

- FastAPI submits jobs and dispatch outbox rows in a single PostgreSQL transaction.
- An independent publisher locks pending outbox rows with `FOR UPDATE SKIP LOCKED` and sends job identifiers to the SQS-compatible queue.
- Workers process SHA-256 jobs under a PostgreSQL row lock. Terminal-state checks make redelivery safe at the commit boundary. The execution state and audit outbox events commit together.
- PostgreSQL stores the attempt counter and retry eligibility timestamp. Classified task failures back off for two and four seconds and terminate at the third recorded attempt. Unexpected exceptions roll back the execution transaction.
- An independent audit publisher writes stable event IDs conditionally to DynamoDB. History is eventually consistent with PostgreSQL and supports cursor pagination with strongly consistent table reads.

## Remaining roadmap

The seven-day local engineering roadmap is complete.
Remaining publication and deployment work includes:

1. Publish the verified repository and validate hosted GitHub Actions.
2. Evaluate live AWS deployment when explicitly authorized.
3. Extend performance evaluation with sustained workloads and external clients.
4. Reconsider execution leases and fencing for longer or side-effecting tasks.

## Baseline limitations

At handover, queue retries used the default visibility timeout and had no redrive policy. A failed send acknowledgement can cause duplicate publication. A worker crash can cause execution to repeat before a result commits. Audit history can lag while the audit publisher or DynamoDB is unavailable.

## Day 4 checkpoint

SQS retry scheduling and dead-letter routing are implemented and verified. The worker reads the committed retry timestamp after a retry outcome and rounds the remaining delay up to whole seconds for SQS. PostgreSQL still checks eligibility under the row lock. The follow-up SQL read preserves the execution repository's outcome interface and lets concurrent changes influence scheduling. A failed visibility call leaves the delivery unacknowledged and the SQL commit intact. Republishing a delayed copy would add another send/acknowledge failure window and create a new receive counter.

Publisher and worker startup configure the source queue in place with a 30-second default visibility timeout and an eight-receive limit. This leaves room for transient deliveries beyond the three computational attempts. The broker moves repeatedly unacknowledged messages to the companion `-dlq`, including malformed bodies that the worker rejects before accessing SQL. Contention and infrastructure errors can spend queue receives while preserving the computational retry budget.

All 99 tests passed with 88% statement coverage. The suite tested scheduled redelivery against PostgreSQL and ElasticMQ, poison-message routing on new and existing queues, visibility rounding, and recovery after an injected visibility failure. Ruff, dependency checks, and Alembic schema checks passed. The runtime entry point remains outside automated coverage.

A valid job can remain pending after its delivery reaches the dead-letter queue until an operator applies reconciliation. The current 30-second timeout is appropriate for the short hash operation. Longer tasks would need reassessment of visibility renewal and lock duration.

### Dead-letter reconciliation

Run `python -m nexus.runtime reconcile-dlq --limit 10` for a preview. Add `--apply` to replay pending jobs and acknowledge stale terminal deliveries. The command processes up to 100 available deliveries per invocation, and preview receives temporarily hide messages for the queue visibility period. Malformed bodies, missing jobs, and persisted running jobs stay in the DLQ for investigation. Pending deliveries are sent before the original is acknowledged. Replay leaves the SQL job, retry timestamp, attempt budget, and outbox history intact. An ambiguous send or failed DLQ acknowledgement can generate duplicates. The SQL row lock and terminal-state check protect the result, including when the job changes state between reconciliation and replay.

The local suite passed 104 tests with 95% overall coverage and 67% runtime coverage. Tests covered real ElasticMQ dead-letter routing, preview and replay through the CLI, and injected send and acknowledgement failures followed by duplicate source delivery. PostgreSQL recorded one attempt and one completion despite replaying twice.

### Worker termination and execution leases

The crash integration test runs a real worker subprocess with a test hook that pauses after computing the hash inside the open transaction. SIGKILL left the job pending, the SQL attempt counter at zero, and the audit outbox empty. The replacement worker received the original message after visibility expiry and committed the expected hash **30.03 s after SIGKILL** in the measured run. A deliberately published duplicate was acknowledged with an already-terminal outcome. The final state had one committed attempt and exactly one started/completed audit pair.

Execution leases are deferred. The current workload is a bounded, side-effect-free SHA-256 calculation over at most 65,536 characters. The PostgreSQL connection owns the row lock and a killed worker's transaction rolls back. Queue visibility expiry supplies redelivery. A SQL lease would add heartbeats, expiry races, and fencing to the commit path while still leaving the broker visibility timeout in place. Revisit leases and visibility renewal if longer jobs, external effects, or measured stuck transactions make holding the row lock impractical. A live worker stuck inside a transaction can still hold the lock and exhaust queue delivery attempts.

The local regression checkpoint passed 105 tests with 97% overall and 82% runtime statement coverage using Coverage.py subprocess instrumentation.

### DynamoDB outage and final Day 4 verification

The opt-in test runs the real dispatch publisher, worker, and audit publisher as subprocesses. It stops only DynamoDB Local with Docker Compose, submits three jobs through the transactional SQL repository, and waits for the original audit process to observe a connection error. All three jobs completed while DynamoDB was offline and their six audit rows remained undelivered. The same audit process drained the backlog after the container restarted. DynamoDB held three histories with one started/completed pair each. Clearing one SQL delivery marker forced a retry of the corresponding DynamoDB write, and the stored history stayed identical.

In the final full run, the worker recovered in **30.21 s** from SIGKILL to observed completion. From completion of the DynamoDB stop command, all three SQL results were observed in **0.13 s**. From the restart request, all six audit events were marked delivered in **3.56 s**, with **zero** remaining for the experiment. These are local fault-experiment observations, including polling and startup overhead. They are workload- and environment-specific.

To repeat the outage test, use the integration environment in AGENTS.md and enable `NEXUS_TEST_DYNAMODB_OUTAGE=1` before running pytest. It temporarily stops and restarts the local Compose service and uses a uniquely named test table, disposable queues, and the `nexus_test` database. To measure subprocess coverage with Coverage.py 7.10 or newer, pass `--cov=nexus --cov-config=<path>` with a coverage configuration containing `[run]` and `patch = subprocess`.

Final Day 4 validation passed **106 tests** with **99% overall** and **96% runtime** statement coverage with subprocess tracing. Ruff, `pip check`, and Alembic's revision and schema checks passed. The audit experiment covers outage recovery after startup. A cold start during a DynamoDB outage can still fail during table initialization. Audit history is eventually consistent, and dead-letter replay remains bounded and operator-controlled.

## Day 5 deployment

The Docker image runs the API and all processing roles as an unprivileged user. Compose starts PostgreSQL, ElasticMQ and DynamoDB Local, runs Alembic as a one-shot gate, and initializes the queues and audit table from the runtime entry points. API readiness checks PostgreSQL. Infrastructure probes exercise actual service operations, and long-lived runners publish health after successful iterations. Compose forwards SIGTERM through an init process and allows 45 seconds for cleanup. The worker service defaults to two replicas and supports Compose scaling.

PostgreSQL and DynamoDB retain their named volumes. A root one-shot job adjusts ownership of the DynamoDB data directory before the emulator starts as its normal user. ElasticMQ persists queues and messages to H2 in a separate named volume. Switching an existing in-memory queue to the new configuration requires preserving or draining its messages before the broker is recreated. The verified deployment used an isolated project and alternate host ports.

A fresh deployment without an environment file passed with three worker replicas, six correct API results and twelve audit events. A second scenario recreated ElasticMQ with six dispatched messages and stopped workers, then verified completion and audit delivery when workers returned. The audit publisher also handled a cold start with DynamoDB stopped. Its initialization retried while SQL work completed, and its original container became healthy after DynamoDB returned without a Docker restart. The deployment checkpoint ran 109 regression tests successfully, with the separately opt-in Day 4 outage test skipped. Container versions and Python runtime dependencies are pinned.

### Observability

The API emits JSON request logs and exposes request counts and latency histograms by method, route template and status. Runtime JSON logs carry role, host and outcome, with identifiers available in logs for dispatch and audit delivery. Worker audit identities distinguish container replicas. Runtime metrics expose iteration counts by outcome, iteration latency and dependency initialization failures. Job IDs and raw URL paths stay out of metric labels. Worker iteration duration includes long polling and cannot be used as job execution latency. The optional Prometheus profile uses Compose DNS to discover each runtime replica, with no Docker socket or public runtime exporter bindings.

All 41 unit tests passed at this checkpoint. The real three-replica deployment emitted structured API logs and the expected published, completed and delivered counters on another six-job run. Prometheus reported all six scrape targets up, including the API, two publishers and three workers. Metrics and monitoring storage are local and ephemeral. Throughput benchmarks and backlog alerting remain future work.

### CI, dependency locks and final Day 5 verification

The workflow separates lint and unit tests, integration with an isolated migrated `nexus_test` database, and container build and fault smoke tests. It collects JUnit and coverage XML, uses read-only repository permissions, and pins GitHub Actions by commit. The Docker build and CI install exact Linux Python runtime and development versions, with explicit declarations for directly used dotenv, Botocore, Prometheus and test tooling. The lock files pin versions, not package hashes. Local `actionlint` passed and the GitHub Python distribution manifest confirms the pinned Python release for Ubuntu 24.04 x64. The hosted workflow has yet to run.

A clean Python 3.12.16 environment installed the pinned dependencies and passed `pip check`, Ruff, 50 unit tests, and the 122-test regression run against isolated Compose service containers. Alembic migrated the new test database to `0004` and found no schema drift. Full-suite statement coverage was **97% overall** and **90% for the processing runtime**. The separate container smoke run exercised the API entry point outside pytest coverage.

With the final image, an empty Compose project booted without an environment file and used the default two workers. It verified six submitted job results, twelve audit events, structured logs and runtime counters, with the broker recreation and audit cold-start exercises enabled. On Compose stop, Uvicorn logged completion of its application shutdown and both workers and both publishers exited cleanly. The verification projects were stopped with their volumes retained.

The local stack runs on one host, its named volumes provide persistence without redundancy, and Docker health status signals a problem without automatically restarting an unhealthy process. Runtime heartbeats reflect recent successful iterations, so an idle role may first detect a downstream outage when it needs that dependency. The optional monitoring profile has no durable metrics retention or alert rules. See the [AWS deployment evaluation](../infrastructure/AWS_DEPLOYMENT.md) for a potential ECS, RDS, SQS and DynamoDB design and its Terraform ownership boundaries. The evaluation used documentation only, and no cloud resources were provisioned.

## Day 6 performance evaluation

The benchmark harness uses an isolated Compose overlay, repeated bursts, correctness checks, SQL stage timestamps, PostgreSQL activity sampling, and Docker CPU and memory samples. A pilot verified the unchanged one-round task and a bounded benchmark-only chained SHA-256 profile. The full matrix and publisher counterfactuals are measured separately from the fault and regression runs.

### Measured Day 6 results

The complete [performance report](../benchmarks/REPORT.md) retains 66 trials, 19,800 measured job results, 39,600 audit outbox events, the raw timestamps and resource samples, and four figures. Trials used an isolated local Compose stack and varied workers from 1 to 8 and HTTP concurrency from 4 to 32. One-round SHA-256 exposed coordination costs. The bounded, benchmark-only CPU profile showed 38.8, 80.3, 143.8 and 157.5 jobs/s at concurrency 32 for 1, 2, 4 and 8 workers. At four workers in the short-task diagnostic, a second dispatch publisher improved median throughput from 147.5 to 269.0 jobs/s with substantial trial variation. A second audit publisher reduced median trial audit p95 from 6.673 to 4.153 s. An API pool cap experiment increased throughput in its tested block, while API tail latencies overlapped. Publisher and pool defaults were retained.

One trial overlapped a host suspend. Its measurements remain in the dataset and are explicitly labeled in the report. Follow-up duplication experiments identified a second visibility interval for some terminal duplicates. A change to recognize a committed terminal status after a skipped claim reduced median drain from 60.77 to 30.77 s across three trials per version. Each trial verified 20 job results after injecting 40 additional copies and observed zero dead letters. The new PostgreSQL integration cases hold the row lock on both failed and succeeded jobs and verify the terminal outcome without execution.

Final checks passed **128 tests**, with 97% overall and 90% runtime statement coverage, plus Ruff, `pip check`, and Alembic schema checks at `0004`. Repeated real fault trials measured 30.05–30.22 s worker crash recovery and 3.46–4.54 s DynamoDB recovery for six audit events. The final post-change regression observed 30.17 s and 3.45 s respectively. The benchmark and recovery projects were stopped with their volumes retained. These are single-host burst and fault observations. Longer steady-state campaigns and external clients are necessary before claiming production capacity.

## Day 7 portfolio and final verification

The final portfolio milestone documents system architecture,
API contracts, transaction boundaries, failure semantics,
engineering decisions and technical interview explanations.

The README includes measured performance results, benchmark
figures and a reproducible local API quickstart.

### Final local verification

- Python 3.12.16.
- 54 unit tests passed.
- All 128 regression tests passed in 59.79 seconds.
- Overall statement coverage: 97%.
- Processing runtime statement coverage: 90%.
- Ruff and dependency consistency checks passed.
- Alembic revision 0004 is current with no schema drift.
- Docker Compose configuration validation passed.
- Documentation links, code fences and whitespace checks passed.
- Gitleaks publication snapshot scan reported no leaks across
  approximately 23.02 MB of scanned content.

The final regression used an isolated Docker Compose project
with alternate loopback ports and enabled the DynamoDB outage
experiment. Test infrastructure was stopped afterward without
deleting its volumes.

No application behavior changed during the portfolio milestone.

### Publication boundaries

The local implementation and fault experiments are verified.
Hosted GitHub Actions and live AWS deployment are not yet
verified.

The measured results characterize single-host synthetic workloads
and do not establish production capacity or service-level guarantees.
