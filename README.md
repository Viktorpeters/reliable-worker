# reliable-worker

[![CI/CD](https://github.com/viktorpeters/reliable-worker/actions/workflows/ci.yml/badge.svg)](https://github.com/viktorpeters/reliable-worker/actions/workflows/ci.yml)
[![Security](https://github.com/viktorpeters/reliable-worker/actions/workflows/security.yml/badge.svg)](https://github.com/viktorpeters/reliable-worker/actions/workflows/security.yml)
[![Go](https://img.shields.io/badge/Go-1.24-00ADD8.svg)](go.mod)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

**A RabbitMQ job worker in Go that does not lose jobs and does not do them twice**, even when workers crash, downstream services fail, and messages are delivered more than once.

Retries with delay queues · dead-letter queue · idempotent processing · graceful shutdown · automatic reconnect · Prometheus metrics · a chaos test that SIGKILLs workers under load in CI.

---

## Why this exists

Sending emails, SMS, receipts or report cards from inside an HTTP request makes the request slow and fragile: if the SMS gateway is down, the user's checkout fails. Moving that work to a queue fixes that, but creates three new problems:

| Problem | What goes wrong | How this worker handles it |
|---|---|---|
| Downstream is flaky | One failure and the job is lost, or retried in a tight loop that hammers the failing service | **Delay queues**: retry after 5 s, 30 s, 2 min, 10 min, without holding a worker |
| Some jobs can never succeed | A bad payload retries forever and clogs the queue | **Permanent errors and exhausted retries go to a DLQ** with the reason attached |
| Brokers deliver at least once | A worker finishes, crashes before its ack, and the job runs again: two emails, two charges | **Idempotency store** in Redis plus idempotent side effects |

## Architecture

```mermaid
flowchart LR
  P[Producer] -->|publish + confirm| X((exchange<br/>jobs))
  X -->|work| W[[jobs.work<br/>quorum queue]]
  W --> C1[worker]
  W --> C2[worker]
  W --> C3[worker]
  C1 & C2 & C3 <-->|claim / done| R[(Redis<br/>idempotency)]
  C1 -->|failed, attempt n| R1[[jobs.retry.0 · 5s]]
  C1 --> R2[[jobs.retry.1 · 30s]]
  C1 --> R3[[jobs.retry.2 · 2m]]
  C1 --> R4[[jobs.retry.3 · 10m]]
  R1 & R2 & R3 & R4 -.TTL expires, dead-letter back.-> X
  C1 -->|permanent / out of attempts| D[[jobs.dlq]]
```

**Retries hold nothing.** A failed job is re-published to a delay queue whose messages expire after a fixed TTL and dead-letter back into the work queue. No sleeping goroutines, no in-memory timers, no lost retries when a worker restarts.

**Publish, then ack.** Retries and dead letters are published with **publisher confirms** before the original message is acknowledged. A crash in between can only produce a duplicate, never a loss, and duplicates are absorbed by the next layer.

## Exactly-once *effects* on an at-least-once broker

No broker can promise exactly-once delivery. This worker gets the result you actually want, **each job's effect happening once**, with two layers:

1. **Idempotency store** (Redis, one atomic Lua script): before running a job, a worker claims its ID with a lease. Already done? Ack the duplicate. Claimed by another live worker? Defer it. A worker that crashes mid-job loses its lease when it expires, so the job is never stuck.
2. **Idempotent side effects**: the example handler records its effect with `SET NX` keyed by job ID, so even a crash *after* sending and *before* marking done cannot send twice. Real handlers do the same with an idempotency key on the downstream API, or a unique constraint in the database.

If Redis is unreachable, the worker **defers** the job instead of running it blind, and does not burn a retry attempt.

## Graceful shutdown

On `SIGTERM` (a deploy, a scale-down, Kubernetes evicting a pod) the worker:

1. stops taking new messages from the broker,
2. lets in-flight jobs finish (up to `SHUTDOWN_TIMEOUT`, default 25 s),
3. then exits. Anything not finished stays unacked and RabbitMQ hands it to another worker.

`stop_grace_period` in Compose (and `terminationGracePeriodSeconds` in Kubernetes) should be a little longer than `SHUTDOWN_TIMEOUT`.

## Quick start

```bash
make up          # RabbitMQ, Redis and 3 workers (20% of attempts fail on purpose)
make publish     # 5,000 jobs, 1% of them invalid
open http://localhost:15672   # RabbitMQ UI (guest / guest): watch work, retry and DLQ queues
```

```bash
docker compose --profile observability up -d   # Prometheus on http://localhost:9090, scraping every worker
```

## Chaos test

```bash
make chaos
```

[`scripts/chaos.sh`](scripts/chaos.sh) publishes 3,000 jobs, **SIGKILLs a random worker six times** while they are being processed (no graceful shutdown, the worst case), lets Compose replace them, then checks:

- every job ended exactly once: `side effects applied + dead-lettered == published`,
- **no side effect ran twice**: `applied <= valid jobs`,
- every invalid job is in the DLQ.

It also reports how many redeliveries were caught by the idempotency layer. This runs on every push in CI.

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `AMQP_URL` | `amqp://guest:guest@localhost:5672/` | RabbitMQ |
| `REDIS_URL` | `redis://localhost:6379/0` | Idempotency store |
| `CONCURRENCY` | `16` | Jobs processed at once; also the broker prefetch, so a worker never hoards messages it can't start |
| `RETRY_DELAYS` | `5s,30s,2m,10m` | One delay queue per entry; attempts = entries + 1 |
| `HANDLER_TIMEOUT` | `30s` | A job running longer is cancelled and retried |
| `SHUTDOWN_TIMEOUT` | `25s` | How long to drain on SIGTERM |
| `HTTP_ADDR` | `:8080` | `/healthz`, `/readyz`, `/metrics` |
| `FAIL_RATE` | `0` | Demo handler only: fraction of attempts that fail |
| `LOG_LEVEL` | `info` | Structured JSON logs via `log/slog` |

## Metrics

| Metric | Type | Use |
|---|---|---|
| `worker_jobs_total{outcome}` | counter | `ack`, `retry`, `dead_letter`, `duplicate`, `deferred`. Alert on a rising `dead_letter` rate. |
| `worker_in_flight` | gauge | Saturation. Near `CONCURRENCY` for long means scale out. |
| `worker_handler_duration_seconds` | histogram | p50/p95/p99 of the real work. |

`/readyz` returns `503` until the worker is connected and consuming, so orchestrators only count it as ready when it is actually doing work.

## Adding a job type

```go
handlers := map[string]job.Handler{
    "email.send":  handlers.Email{Redis: rdb},
    "sms.send":    job.HandlerFunc(func(ctx context.Context, j job.Job) error {
        var p struct{ To, Text string }
        if err := json.Unmarshal(j.Payload, &p); err != nil {
            return job.Permanent(err)          // bad input: straight to the DLQ
        }
        return gateway.Send(ctx, p.To, p.Text, j.ID) // pass j.ID as the provider's idempotency key
    }),
}
```

Return `job.Permanent(err)` for failures retrying cannot fix. Any other error is retried on the schedule.

## Project layout

```
cmd/worker        the worker binary
cmd/publisher     demo producer with publisher confirms
cmd/healthcheck   probe for HEALTHCHECK in a distroless image
internal/processor  the decision logic for one delivery (broker-independent, fully unit tested)
internal/broker     RabbitMQ topology, consumer, reconnect, confirms
internal/idempotency  Store interface, Redis (Lua) and in-memory implementations
internal/retry      retry policy
internal/metrics    Prometheus exposition
test/               integration test against real RabbitMQ + Redis
scripts/chaos.sh    chaos test
```

## Testing

```bash
make test         # unit tests with -race: every path through the processor, concurrency, panics, timeouts, store outage
make up && make integration   # real RabbitMQ + Redis, worker restarted mid-run
make chaos        # SIGKILL under load
```

## CI/CD

```mermaid
flowchart LR
  P[push / PR] --> L[golangci-lint]
  P --> U[unit tests -race<br/>+ Redis service<br/>+ coverage]
  P --> I[integration<br/>RabbitMQ + Redis services]
  U & I --> C[chaos test<br/>docker compose + SIGKILL]
  L & C --> M{main?}
  M -- yes --> G[multi-arch image<br/>amd64 + arm64 to GHCR<br/>SBOM + provenance]
```

| Workflow | Trigger | What it does |
|---|---|---|
| [`ci.yml`](.github/workflows/ci.yml) | push, PR | golangci-lint, `go mod verify`, `go vet`, unit tests with `-race` and coverage, integration tests against **RabbitMQ and Redis service containers**, the **chaos test**, then on `main` a **multi-arch image** to GHCR with SBOM and provenance. |
| [`security.yml`](.github/workflows/security.yml) | push, PR, weekly | **gitleaks**, **govulncheck**, **CodeQL**, **Trivy** image scan. |
| [`release.yml`](.github/workflows/release.yml) | tag `v*.*.*` | Cross-compiled binaries (Linux, macOS, Windows) with `SHA256SUMS` on the GitHub release, plus semver-tagged images. |
| [`dependabot.yml`](.github/dependabot.yml) | weekly | Go modules, Actions and base images. |

The image is a static binary on **distroless** (`static-debian12:nonroot`): no shell, no package manager, non-root, about 10 MB, with a dedicated healthcheck binary since there is no `curl` to call.

## License

[MIT](LICENSE) © Victor Ajayi
