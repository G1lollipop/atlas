# Atlas

Atlas is a distributed job scheduler in Go for fleets that mix CPU and GPU workers. Clients submit jobs with CPU, memory, GPU and VRAM requirements. A leader-elected scheduler picks a worker with room and reserves the capacity in PostgreSQL. The worker then runs the job under a lease it has to keep renewing.

The hard part is staying correct when processes die at the worst moment. Two schedulers must not book the same memory, a worker that lost its job must not overwrite the result of the worker that took over, and a crash between "the work is done" and "the work is recorded" must not repeat the effect.

**What was measured**

- **Crash recovery.** All 7 fault scenarios passed, 41 checks in total, using real API, scheduler and worker processes. In the hardest one, a worker was killed with SIGKILL after committing a database write but before reporting success. A second attempt finished the job, and the write existed exactly once.
- **No lost work under load.** 9,000 jobs submitted over HTTP in 30 trials all succeeded on their first attempt.
- **Scaling, and where it stops.** Going from 1 to 8 workers raised throughput 3.5× (25.0 to 88.6 jobs/s) and cut p95 queue wait from 10.5 s to 2.1 s. Going from 8 to 16 added only 9.8%, and a follow-up experiment looked into why.

These are results from one local machine with simulated 50 ms handlers. They describe how the scheduler behaves and are not production capacity figures. GPU capacity is simulated throughout.

**Built with** Go 1.26, PostgreSQL, Redis, OpenTelemetry and Jaeger, Prometheus and Grafana, Docker Compose, Kubernetes manifests with optional KEDA scaling, and S3/MinIO artifact storage.

[Failure tests](docs/CHAOS.md) · [Benchmarks](docs/BENCHMARKS.md) · [Architecture](docs/ARCHITECTURE.md) · [Run it](#run-it-locally) · [What came from upstream](#origin-and-what-was-added)

## How a job moves through Atlas

```mermaid
flowchart LR
    Client -->|submit job| API
    API --> DB[(PostgreSQL)]
    Leader[Scheduler leader] -->|pick worker, reserve capacity| DB
    DB -->|claim own assignment| CPU[CPU workers]
    DB -->|claim own assignment| GPU[GPU workers]
    CPU -->|renew lease, save result| DB
    GPU -->|renew lease, save result| DB
    Standby[Standby scheduler] -.->|takes over if leader dies| DB
```

PostgreSQL holds every job, assignment, reservation and lease, so there is one place to recover from and no separate message broker. Redis handles caching and the shared rate limit, and never decides who owns a job.

## Engineering highlights

### Placement that cannot overbook a worker

A scheduler's view of free capacity is out of date as soon as it is read. Atlas treats that view as a plan and checks it again inside the assignment transaction: it locks the worker row, adds up what that worker has already been promised, and commits only if the job still fits. Reservations are calculated from the assigned and running jobs themselves, so there is no separate counter to drift after a crash.

Four placement policies share the same fit checks: FirstFit, LeastLoaded, BestFit and PriorityAware. PriorityAware is the default. It combines priority with waiting time and avoids putting small GPU jobs on large GPUs. [Policy code](internal/scheduler/policies.go) · [Scheduling rules](docs/RESOURCE_SCHEDULING.md)

Integration tests run this against a real PostgreSQL. In one, two 12 GB jobs race for a 16 GB worker and only one may be placed. In another, 32 workers compete for a single job and exactly one may win. A third runs 96 jobs across 32 worker pools and checks that every job is handled once and no worker exceeds its capacity.

### Recovery without duplicate effects

Each lease belongs to one worker and one attempt. Workers renew at a third of the lease duration, and every completion, failure or renewal must match the worker, the attempt number and a lease that is still live. A worker that stalls and comes back late has its result rejected.

That protects Atlas's own records, but it cannot undo something a handler already did. Every run therefore carries an execution key that stays the same across retries, and database handlers can commit their effect and that key in one transaction. A later attempt finds the key and returns the stored result. Delivery is at least once; effects on outside systems still need the receiving system to honor the key. [Design decision](docs/adr/0003-at-least-once.md)

The failure tests start real processes and break them on purpose:

| Fault | What happened |
| --- | --- |
| Worker killed after its write committed, before reporting success | Attempt 2 succeeded with the same execution key; one row written |
| Worker killed while holding a lease | Attempt 2 succeeded after the lease expired |
| Scheduler leader killed | The standby took the lock and scheduled new work |
| Handler ran past its timeout | Retried, and only the current attempt's result was kept |
| PostgreSQL connections cut | Submission failed with no partial job, then recovered |
| Redis connections cut | Requests refused with 503 and no job created, then recovered |
| Worker told to shut down (SIGTERM) | In-flight work finished and nothing new was claimed; a handler that ignored cancellation was replaced after its lease expired |

The connection faults were injected through proxies. Database restarts, disk loss and network partitions were not tested. [Raw report](docs/benchmarks/2026-09-30/chaos/report.json)

### A scaling limit, measured and investigated

Each trial submitted 300 jobs through the HTTP API with the BestFit policy. Values are medians of three trials, on 6 logical CPUs under WSL2 with PostgreSQL 18.6.

| Workers | Jobs/s | P95 queue wait | Mean database CPU (cores) |
| ---: | ---: | ---: | ---: |
| 1 | 25.0 | 10.49 s | 0.12 |
| 2 | 42.7 | 5.51 s | 0.19 |
| 4 | 65.2 | 3.03 s | 0.31 |
| 8 | 88.6 | 2.06 s | 0.52 |
| 16 | 97.2 | 2.12 s | 0.81 |

From 8 to 16 workers, database CPU rose about 56% for 9.8% more throughput, which pointed to coordination cost. A follow-up changed one setting, scheduler polling from 100 ms to 20 ms, and eight workers went from 88.6 to 101.1 jobs/s. Sampled lock waiting rose as well, so polling is one contributor and not the whole explanation.

The policy comparison was also reported as measured. On a mix of 70% CPU, 20% small-GPU and 10% large-GPU jobs, BestFit put fewer small jobs on large GPUs than FirstFit (15 of 60 versus 18 of 60) but did not improve throughput (51.5 versus 54.0 jobs/s, with overlapping ranges). [Full method, limits and raw data](docs/BENCHMARKS.md)

### Protection when demand exceeds capacity

Atlas limits the backlog globally, per queue and per tenant. The limits are checked in one serialized transaction, so several API replicas cannot jointly exceed them, and a client over the limit gets a 429. The request rate limit is a token bucket in Redis shared by all API replicas. Failed jobs retry with capped, jittered backoff, then move to a dead-letter queue where an operator can inspect, retry or discard them. Running jobs can be canceled.

### One trace for the whole life of a job

Submission, scheduling and execution happen in different processes at different times, which normally breaks a trace into unrelated pieces. Atlas stores the W3C trace context with the job, so each step continues the same trace, including after a retry or a crash. A verification run exported a single 37-span trace covering the API, scheduler and worker. Four Grafana dashboards show queue depth, worker reservations, retries and recovered leases. [Trace evidence](docs/OBSERVABILITY-VERIFICATION.md) · [Metrics guide](docs/OBSERVABILITY.md)

### Testing

The repository has 155 Go test functions, up from 31 in the code it started from. CI runs the suite with the race detector against real PostgreSQL and Redis, along with vet, lint and four Docker image builds. [Test guide](docs/TESTING.md)

## What has not been proven

- No job has run on a physical GPU. GPU workers advertise simulated devices, and the built-in embedding and inference handlers are small CPU examples.
- The current CPU and GPU pool manifests and the KEDA scaling rules were checked statically, not on a live cluster.
- The benchmarks are short batches on one shared machine, with three trials per setting.

## Run it locally

With Docker running:

```sh
docker compose up --build
curl http://localhost:8080/healthz
```

| Service | Address |
| --- | --- |
| API | `localhost:8080` |
| Grafana | `localhost:3000` |
| Prometheus | `localhost:9093` |
| Jaeger | `localhost:16686` |

Requests under `/v1` need a signed token; see the [API guide](docs/API.md). The [workload guide](docs/WORKLOADS.md) has example embedding, inference and batch jobs, and the [Kubernetes guide](docs/KUBERNETES.md) covers deployment and optional KEDA scaling.

For development, use Go 1.26.5. Tests that need a database or Redis are skipped unless these variables point to disposable services:

```sh
export DATABASE_URL='postgres://USER:PASSWORD@localhost:5432/atlas?sslmode=disable'
export ATLAS_TEST_DATABASE_URL="$DATABASE_URL"
export REDIS_ADDR='localhost:6379'
go test -race -count=1 ./...
```

The [experiment runbook](docs/EXPERIMENT-RUNBOOK.md) reproduces the benchmarks and failure tests.

## Origin and what was added

Atlas started from a snapshot of [Taskflow by Manav0559](https://github.com/Manav0559/taskflow) at commit `64bb4d9`.

**Taskflow provided** the REST API with JWT authentication, cron and dependency scheduling, the PostgreSQL queue using `SKIP LOCKED`, basic leases with expiry recovery, retries and dead-letter records, advisory-lock leader election, Redis caching, a PostgreSQL read replica, an in-memory rate limiter, per-service tracing, Docker Compose, basic Kubernetes manifests, CI, and Terraform files.

**Atlas added** resource requirements and worker capacity, transactional reservations, the four placement policies, separate CPU and GPU worker pools with optional KEDA scaling, lease renewal and attempt checks, execution keys, graceful draining, cancellation, dead-letter operations, backlog limits, the shared Redis rate limit, artifact storage, tracing across processes, new dashboards, and the benchmark and failure-test tooling.

Several of these fixed gaps in the starting code. Its workers never renewed a lease, so a healthy job that outlived its lease could be handed to another worker. Completions were matched by run ID alone, so a late worker could overwrite a newer result. Its scheduler read at most 10,000 active jobs per pass; Atlas pages through all of them.

Numbers in this README come from Atlas. [VERIFICATION.md](docs/VERIFICATION.md) holds the older Taskflow measurements, and [PROVENANCE.md](docs/PROVENANCE.md) records the source and its license status.

## More documentation

[Architecture](docs/ARCHITECTURE.md) · [Why PostgreSQL is the source of truth](docs/adr/0001-postgres-source-of-truth.md) · [Hybrid scheduling](docs/adr/0002-hybrid-scheduling.md) · [Leases and heartbeats](docs/adr/0004-lease-and-heartbeat.md) · [Leader election and etcd](docs/adr/0005-postgres-election-and-etcd.md) · [Acceptance record](docs/FINAL-VERIFICATION.md)

The companion [predictive autoscaler](https://github.com/G1lollipop/atlas-predictive-autoscaler) forecasts Atlas job arrivals and tests, by offline replay, when a forecast improves worker scaling.
