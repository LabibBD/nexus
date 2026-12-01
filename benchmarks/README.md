# NEXUS benchmark harness

The harness uses an isolated Docker Compose project, real API and worker processes, PostgreSQL, ElasticMQ and DynamoDB Local. It retains the benchmark project's jobs and events.

```bash
unset PYTHONPATH PYTHONHOME
export PYTHONNOUSERSITE=1 PYTEST_DISABLE_PLUGIN_AUTOLOAD=1
export COMPOSE_PROJECT_NAME=nexus-bench-local
export NEXUS_API_PORT=48080 NEXUS_POSTGRES_PORT=45432
export NEXUS_SQS_PORT=49324 NEXUS_DYNAMODB_PORT=48000

docker compose --env-file /dev/null -f compose.yaml -f benchmarks/compose.yaml up -d --build --wait
python -m benchmarks.run /tmp/nexus-results --jobs 300 --warmup 60 --trials 3 --publisher-diagnostic
docker compose --env-file /dev/null -f compose.yaml -f benchmarks/compose.yaml stop
```

Run from the repository root in Python 3.12 with the pinned Linux development dependencies and the package installed. Use a new results directory, free alternative loopback ports and a fresh Compose project for each campaign. Keep the host awake during the trials. Stop the benchmark project when finished to free resources while retaining its volumes. A pilot can use `--workers 2 --concurrency 4 --rounds 1 --jobs 36 --warmup 8 --trials 1`.

## Measurement design

- The matrix uses 1, 2, 4 and 8 workers, HTTP concurrency limits 4 and 32, and one dispatch and one audit publisher. A seeded shuffle orders configurations. Each configuration warms up, drains through the audit publisher, and runs repeated trials on a reused HTTP connection pool. Trials start after previous audit work drains.
- The 16 KiB ASCII input cycles through sixteen variants with expected outputs precomputed outside the timed windows. The one-round profile matches production SHA-256. The 2,048-round profile chains digests in a benchmark-only worker. The API, SQL transaction boundaries and production task are unchanged. The benchmark worker bounds its profile to 4,096 rounds and the existing input limit.
- API latency covers request start through the HTTP response on the load generator and uses a monotonic clock. End-to-end latency covers request start through the terminal SQL timestamp. Throughput divides the job count by the interval from the first POST start to the final terminal SQL timestamp in the burst. The terminal timestamp is set just before the commit. Latency percentiles use linear interpolation within each trial.
- Dispatch lag runs from SQL job creation to the dispatch publication timestamp. Queue-to-start is signed because queue visibility after send can precede the publisher's SQL marker. Worker latency runs from the started audit event to the terminal job timestamp. Audit lag measures event creation through the delivery marker set after DynamoDB accepts the write.
- Every measured job must have a distinct ID, the expected digest, one committed attempt and one started/completed audit pair. The harness samples eight strongly consistent DynamoDB histories and four API reads after each timed window. The fault workload verifies all duplicate-job histories, injects two additional messages per job, measures classified retry spacing and verifies terminal failure at three attempts.
- PostgreSQL activity is sampled nominally every 250 ms by role using `application_name`. Sampling can miss brief waits, and `SKIP LOCKED` can skip without exposing a lock wait. Docker stats samples CPU and working-set memory per container through the audit drain. A sample can straddle the end of a short trial. A Docker CPU percentage of 100% corresponds to one logical core. The load generator and services share one host.
- The publisher diagnostic holds four workers, high concurrency and the one-round workload fixed while varying dispatch and audit publisher counts independently. It keeps the same outbox transactions and locks.

`jobs.csv` and `audit.csv` contain raw timestamps and timings. `trials.jsonl` records every trial. `resources.csv` and `postgres.csv` contain resource and connection samples. `faults.csv` contains duplicate and retry trials. `metadata.json` records the revision, resource configuration, OS and images.

## Diagnostics and plots

While the benchmark containers still exist, `python -m benchmarks.publisher_spans /tmp/nexus-results` extracts logged dispatch and audit service times for matching IDs. Scaling down can remove a replica's logs, so check extracted counts against the dataset before using spans.

To compare API pool caps of 15 and 32, run the following commands sequentially on the same dedicated stack. The diagnostic overlay keeps five retained pool connections and changes only the overflow limit.

```bash
NEXUS_BENCH_API_MAX_OVERFLOW=10 python -m benchmarks.pool /tmp/nexus-pool-15 --workers 4 --concurrency 32 --rounds 1 --jobs 300 --warmup 60 --trials 3
NEXUS_BENCH_API_MAX_OVERFLOW=27 python -m benchmarks.pool /tmp/nexus-pool-32 --workers 4 --concurrency 32 --rounds 1 --jobs 300 --warmup 60 --trials 3
```

Install the pins in `benchmarks/requirements.txt` for plotting and summary generation. Run `python -m benchmarks.calibrate /tmp/nexus-hash-cost.csv` outside the timed trials to measure raw compute cost. Run `python -m benchmarks.summarize /tmp/nexus-results` to verify raw counts and generate configuration summaries. Run `python -m benchmarks.plot /tmp/nexus-results /tmp/nexus-charts` to recreate the figures from the full default matrix and publisher experiment.

For the independent recovery samples, start only PostgreSQL, ElasticMQ, and DynamoDB with the base Compose file in a separate `nexus-bench-*` project. Create and migrate a database called `nexus_test`, set `NEXUS_TEST_DATABASE_URL` and the two loopback test endpoint variables to the project's alternate ports, and run `python -m benchmarks.recovery /tmp/nexus-recovery --trials 3`. The first trial runs full regressions with coverage. Subsequent trials repeat the real process kill and DynamoDB service stop/restart, keeping every timing and test log.


For the standalone duplicate and retry experiment, start a new isolated benchmark project as above, then run `python -m benchmarks.run /tmp/nexus-fault-results --fault-only --fault-trials 3`. This creates a separate source queue for each repetition and captures queue depth while duplicates drain. The benchmark defaults to a 95-second observation limit. To reproduce the before and after comparison, build the appropriate checkout's application image before each series and use separate projects. The production task API does not expose the benchmark fault or CPU profiles.

The [published report](REPORT.md) links to the retained compressed CSV files, trial summaries, response to the host interruption, and figures under `results/2026-12-01`.
