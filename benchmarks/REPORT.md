# NEXUS performance evaluation

Measured on 2026-12-01. The production SHA-256 path flattened after two workers under the default single dispatch publisher. The CPU profile scaled from **38.8 to 143.8 jobs/s** going from one to four workers at submission concurrency 32. Eight workers reached **157.5 jobs/s**, a further 9.5% gain. The publisher counterfactual identified serial dispatch and audit publication as separate limits.

## Environment and workload

The load generator and all services ran on one Ubuntu 24.04.4 x86-64 laptop with an Intel Core i9-12900HX, 16 physical cores, 24 logical CPUs, and 15.34 GiB RAM as reported by Docker. The kernel was 7.0.0-44-generic. The harness ran on Python 3.12.16, Docker Engine 29.6.2 and Compose 5.3.1. The application stack used the locked Python dependencies, PostgreSQL 16, ElasticMQ 1.7.1 and DynamoDB Local 2.6.0. There were no explicit benchmark-container CPU limits. Exact image IDs and host details are in [metadata.json](results/2026-12-01/metadata.json).

The base matrix crossed two workloads, four worker counts and two HTTP concurrency levels. The publisher controls added four configurations. Each condition had a 60-job warm-up and three 300-job bursts. The API pool comparison added another six measured bursts. In total, **66 measured trials checked 19,800 job results and 39,600 audit outbox events**. These counts exclude warm-ups, pilots and fault trials. Every measured job had the expected digest, one SQL attempt and one started/completed pair. Each trial also sampled eight actual DynamoDB histories and four API reads. See the [reproduction steps](README.md).

The one-round workload performs one SHA-256 operation over 16 KiB. Its unloaded host calibration was **0.0074 ms** per call. The 2,048-round chained profile took **14.59 ms** per call, with a five-sample range of 14.53–14.63 ms. The heavier profile ran only in the benchmark overlay and exposed CPU-parallel scaling that the standard short task could not isolate. The [calibration samples](results/2026-12-01/calibration.csv) and the production handler remain available for comparison.

## Worker and submission scaling

Figures show the median of three trials with min–max shading. The latency triplets show the median trial p50, p95 and p99 in milliseconds. Throughput covers the first POST start through the last terminal SQL timestamp in each burst, which approximates commit time. Audit delivery is measured separately from event creation to the marker written after the DynamoDB put. The complete trial data preserve each percentile and its variability.

![Median throughput and min–max ranges by workload, worker count and concurrency](results/2026-12-01/figures/throughput.png)

| Workload | Concurrency | Workers | Jobs/s median [min–max] | API p50/p95/p99 | Completion p50/p95/p99 | Audit p50/p95/p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| SHA-256 | 4 | 1 | 78.7 [76.7–86.2] | 15.9/25.6/28.1 | 1351.2/2326.7/2428.1 | 2896.0/5095.5/5302.9 |
| SHA-256 | 4 | 2 | 143.8 [141.9–144.8] | 10.7/21.0/23.6 | 710.6/1105.3/1144.8 | 3487.9/6223.9/6504.6 |
| SHA-256 | 4 | 4 | 126.0 [125.4–147.0] | 11.7/23.3/26.6 | 805.8/1082.9/1086.8 | 3699.8/6429.7/6736.6 |
| SHA-256 | 4 | 8 | 140.4 [132.0–148.8] | 9.5/19.4/23.3 | 764.6/1363.1/1391.0 | 3612.3/6222.3/6446.9 |
| SHA-256 | 32 | 1 | 85.8 [75.8–86.0] | 89.4/156.6/183.1 | 1369.5/2577.3/2642.3 | 3114.6/5273.2/5457.9 |
| SHA-256 | 32 | 2 | 141.1 [136.1–143.5] | 93.5/149.4/179.7 | 592.5/1169.9/1249.3 | 3893.7/6614.5/6884.2 |
| SHA-256 | 32 | 4 | 132.3 [123.3–148.0] | 81.7/122.1/149.2 | 809.3/1431.4/1508.4 | 3763.0/6273.2/6461.1 |
| SHA-256 | 32 | 8 | 146.5 [138.0–166.8] | 86.7/140.3/175.6 | 803.0/1253.5/1292.9 | 3605.3/6337.3/6561.2 |
| CPU profile | 4 | 1 | 39.8 [38.0–41.4] | 8.8/14.4/19.1 | 3572.8/6459.9/6783.1 | 217.5/346.4/354.7 |
| CPU profile | 4 | 2 | 81.5 [77.4–81.9] | 9.4/16.7/21.5 | 1556.1/2826.0/2939.6 | 2281.5/4366.3/4520.3 |
| CPU profile | 4 | 4 | 146.6 [138.5–148.1] | 10.5/17.8/26.3 | 748.5/1218.2/1263.4 | 3505.8/6209.6/6469.9 |
| CPU profile | 4 | 8 | 167.7 [162.7–168.7] | 9.8/15.3/21.3 | 601.4/979.5/1006.4 | 3578.6/6390.3/6670.9 |
| CPU profile | 32 | 1 | 38.8 [38.1–39.4] | 79.4/140.0/172.4 | 3488.1/6660.5/6921.9 | 212.7/356.9/368.7 |
| CPU profile | 32 | 2 | 80.3 [78.5–80.4] | 77.8/136.2/169.6 | 1602.5/2870.2/2975.4 | 2237.7/4467.0/4634.0 |
| CPU profile | 32 | 4 | 143.8 [135.7–150.0] | 80.8/131.2/171.3 | 800.8/1271.5/1314.5 | 3497.8/6306.0/6486.2 |
| CPU profile | 32 | 8 | 157.5 [156.8–166.1] | 79.2/158.3/186.3 | 680.1/1048.0/1090.5 | 3928.8/6825.1/7063.4 |

![API, end-to-end and audit latency percentiles at concurrency 32](results/2026-12-01/figures/latency.png)

For production SHA-256 at concurrency 32, two workers increased throughput from 85.8 to 141.1 jobs/s. Four workers reached 132.3 jobs/s and eight reached 146.5 jobs/s, with overlapping ranges from two workers onward. The CPU profile improved about 3.7× with four workers. At high concurrency, the extra four replicas produced a smaller gain while increasing median container working set from **949 to 1,167 MiB** across sampled phases. Resource samples span audit drain as well as execution, so their aggregate CPU medians can fall when the worker burst ends early. Maximum sampled aggregate Docker CPU for the one- and eight-worker CPU configurations was about 221% and 630%, respectively.

![Per-role container CPU and memory footprint for the heavier workload](results/2026-12-01/figures/resources.png)

## Where time went

| Experiment | Observed change |
| --- | --- |
| Production SHA-256, 4 workers, concurrency 32, one dispatch and one audit publisher | 147.5 jobs/s, range 144.3–150.6. Dispatch p95 1.212 s. Audit p95 6.673 s |
| Two dispatch publishers, one audit publisher | 269.0 jobs/s, range 145.1–281.2. Dispatch p95 0.302 s. Audit p95 7.374 s |
| One dispatch publisher, two audit publishers | 168.0 jobs/s, range 143.2–172.1. Audit p95 4.153 s, a 38% reduction in the median of trial p95s |
| Two dispatch and two audit publishers | 242.0 jobs/s, range 133.6–255.6. Audit p95 4.935 s |

![Publisher replica counterfactual with every trial, including the retained suspend outlier](results/2026-12-01/figures/publishers.png)

- **Dispatch and queue polling.** With four workers under the default production configuration at concurrency 32, p95 dispatch lag was 1.398 s, p95 publish-to-worker-start was 2.6 ms, and median worker stage time was 1.4 ms. Doubling dispatch materially reduced the upstream queue. That contrasts with a single CPU-profile worker, where the publish-to-start p95 was 5.830 s. The latter was queueing behind busy workers, while the short-task backlog formed before the queue. There was no evidence that shortening the 2-second long-poll setting would improve the short-task condition.
- **Publisher work and audit overhead.** Matching every matrix ID to runtime logs yielded 14,400 dispatch transaction spans and 28,800 audit transaction spans. Their median/p95 durations were **5.51/9.05 ms** and **13.76/19.14 ms**, respectively, including SQL and remote writes. Each successful job produces two audit writes, which explains how audit lag can grow even as SQL job completions speed up. Separate audit scaling reduced that lag. The single publisher holds its SQL row lock across the external call and commits one row at a time.
- **Connection pool.** The default API pool reached its 15-connection cap. In a separate ordered comparison, setting the cap to 32 raised observed peak API connections from 15 to 22 and median job completion throughput from **135.1 to 153.6 jobs/s**, with ranges 130.9–139.7 and 152.0–165.8. API p95 was effectively unchanged at **139.4 vs. 140.1 ms**, and p99 ranges overlapped. That result supports further investigation of burst headroom. It does not establish an API latency improvement or justify raising the default connection budget for every deployment.
- **PostgreSQL waits.** Across the primary samples, active backend observations included 384 `IO/WALSync` and 182 `LWLock/WALWrite` observations. No heavyweight lock waits were sampled. That points to commit work as a contender, but snapshot counts are not time fractions or an isolated storage benchmark. Row locks can still affect duplicates because `SKIP LOCKED` skips without exposing a lock wait in `pg_stat_activity`.

Trial **19-1** crossed a confirmed host suspend from 13:00:22 to 13:10:48 UTC. Its audit p95 was **633.192 s**. All job completions preceded suspension, and the other two trials in that condition had audit p95s of 7.115 and 7.374 s. All three remain in the raw data and figure. The outage in the measurement environment makes the first audit value unsuitable as a service-only latency claim. The other trials in the same configuration also varied in throughput. [Interruption record](results/2026-12-01/interruption.json)

## Duplicate deliveries, retries and recovery

An initial fault trial verified the jobs in SQL but reached its broker drain deadline with four deliveries still invisible. The first trial and the timeout remain in the [original run log](results/2026-12-01/matrix-run.log.gz). The follow-up used separate queues per repetition and allowed up to 95 seconds for drain. Each before/after trial submitted 20 concurrent jobs with four workers and added two duplicate messages per job.

| Version | Drain time in seconds for each trial | Median | Verified jobs | Injected copies | Dead letters |
| --- | --- | ---: | ---: | ---: | ---: |
| Original | 60.14, 60.77, 60.93 | 60.77 | 60 | 120 | 0 |
| Terminal snapshot check | 30.77, 30.93, 30.71 | 30.77 | 60 | 120 | 0 |

The optimization applies when the claim query returns no row. A nonlocking read of a committed terminal status can acknowledge a duplicate while another transaction holds the row lock. Every computational execution still requires the lock. A locked pending job or missing row still follows the retry path. This costs one indexed read on an unsuccessful claim, and it avoided a second visibility interval in these tests. Every verified job retained one committed attempt and one DynamoDB started/completed pair. [Before samples](results/2026-12-01/fault-before/faults.csv) [After samples](results/2026-12-01/fault-after/faults.csv)

Across the six follow-up trials, the classified failure's first retry gap was **2.020–2.273 s**, its second **4.027–4.039 s**, and terminal failure was observed **6.154–6.437 s** from submission. All exhausted exactly three recorded attempts. In three independent real-process tests, SIGKILL recovery took **30.05–30.22 s**. After a real DynamoDB restart, six audit events drained in **3.46–4.54 s** with zero remaining in each run. Three additional SQL jobs completed during each outage. Final post-change regression passed **128 tests** with **97% total and 90% runtime statement coverage**, including both real fault experiments. The final run observed 30.17 s SIGKILL recovery and a 3.45 s six-event audit drain. [Recovery samples](results/2026-12-01/recovery/recovery.csv)

## Limitations

These results characterize 300-job bursts on one laptop. Min–max bands describe the observed trials and do not provide confidence intervals. The client runs on the server host and latency p99 has only about three tail observations per 300-job trial. PostgreSQL activity samples can miss short waits and do not time pool checkout. Docker resource samples are coarse and include audit drain. The publisher and pool controls were ordered blocks on databases that grew during the run. Cross-service SQL timestamps share the host wall clock, while client request timing is monotonic. The harness now records divergence between those clocks without dropping affected observations. Capacity and recovery on managed AWS services were outside this experiment.
