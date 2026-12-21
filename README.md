# task-scheduler-go

[![CI](https://github.com/kachicelestine/task-scheduler-go/actions/workflows/ci.yml/badge.svg)](https://github.com/kachicelestine/task-scheduler-go/actions/workflows/ci.yml)

A distributed task scheduler in Go. Coordinators and workers run as
separate processes and share nothing but PostgreSQL. One coordinator leads:
it assigns tasks to workers and takes work back from workers that stop.
Every hand-off carries a lease and a fencing token, so a process that has
crashed, paused or been cut off can never overwrite the work of the one
that replaced it.

```mermaid
flowchart LR
    C[clients] -->|REST| A1 & A2 & A3
    subgraph coord ["coordinators: every one serves the API, one leads"]
        A1[coordinator]
        A2[coordinator]
        A3[coordinator]
    end
    A1 & A2 & A3 <-->|"lease, dispatch, recovery"| DB[(PostgreSQL)]
    DB <-->|"claim, heartbeat, outcome"| W1[worker] & W2[worker] & W3[worker]
```

Go and PostgreSQL, with [pgx](https://github.com/jackc/pgx) as the only
direct dependency. The standard library does the rest: HTTP, the
dashboard, and the tests.

- **Leader election with fencing.** Leadership is a lease row with an
  epoch. Every scheduling transaction re-checks the epoch under a share
  lock, so a deposed leader's writes are refused by the database, not
  ruled out by timing.
- **Leases, heartbeats and fencing tokens.** Workers hold each attempt under
  a lease they renew. Every dispatch raises the task's fence, and an
  outcome counts only under the current one, so a zombie worker's late
  result is refused.
- **Retries and a dead-letter queue.** Exponential backoff with full
  jitter, a per-task attempt limit, and replay from the dead-letter queue.
  A worker that shuts down hands its work back without charging an attempt.
- **Push, with polling as the backstop.** `LISTEN/NOTIFY` wakes the leader
  when work arrives and a worker when work is dispatched to it. At a
  steady 100 tasks/s with durable commits, the median task finishes 14 ms
  after it was submitted, against 43 ms with polling alone.
- **Checkable from the data.** Every transition goes into an append-only
  ledger with its fence and the epoch of the term that made it, so each
  guarantee above is a SQL query.

## How it is proven

- **A chaos test** ([test/chaos](test/chaos/chaos_test.go)) builds the real
  binaries and runs 3 coordinators and 4 workers through 800 tasks while it
  kills (`-9`), terminates and pauses (`SIGSTOP`) workers and leaders at
  random for 20 s. It then checks from the database alone that every task
  reached the outcome its payload calls for, with exactly one outcome on
  record; that fences rose by one per dispatch and each outcome carries the
  last; that leader terms never overlapped; and that every scheduling write
  fell inside its term. Three consecutive runs saw 6–11 leader terms,
  48–62 recoveries, 3–7 late outcomes refused by the fence, and a new
  leader at most 271 ms after the previous lease ran out.
- **A conformance suite** runs the store contract against both the
  PostgreSQL and in-memory implementations. Seven safety guards, from the
  fence check on outcomes to the epoch check on leader writes, were each
  removed by hand to confirm a test fails without it.
- **CI** runs `go vet`, staticcheck, `go test -race` against PostgreSQL 18,
  and the chaos test, on every push to `main` and every pull request.
- **Benchmarks** ([docs/benchmarks.md](docs/benchmarks.md)) are
  reproducible with one script. They find the ceilings and explain them
  with evidence. On a two-core laptop, the first durable ceiling turned
  out to be PostgreSQL's `NOTIFY` commit lock, not the disk: 80% of
  backends were queued on it. Sending wake-ups after the commit instead
  roughly doubled throughput (209 → 403 tasks/s with 8 workers) and cut
  the p95 latency under steady load by more than half.

The design, the argument for why it is correct, the failure modes and the
limits are in **[docs/design.md](docs/design.md)**.

## Quick start

Needs Go 1.25 or later.

**One process, nothing to install.** The in-memory store, three embedded
workers, and the dashboard at <http://localhost:8080>. Nothing survives a
restart.

```sh
go run ./cmd/coordinator -open
```

**A cluster on PostgreSQL.** The schema is created and migrated on start-up.

```sh
createdb scheduler
export DATABASE_URL='postgres://postgres:postgres@localhost:5432/scheduler?sslmode=disable'
go build -o bin/ ./cmd/...

bin/coordinator -store postgres -workers 0 -addr :8080 &
bin/coordinator -store postgres -workers 0 -addr :8081 &
bin/worker -capacity 4 &
bin/worker -capacity 4 &
```

Every coordinator serves the API, so use either:

```sh
curl -s localhost:8081/cluster                     # who leads, at which epoch
curl -s -X POST localhost:8080/tasks \
     -d '{"name":"resize","payload":"sleep:300","max_attempts":5}'
curl -s localhost:8081/tasks/task-000001/status
curl -s localhost:8081/tasks/task-000001/events    # its history, with fences and epochs
```

Then break it. `kill -9` the leader, and the other coordinator takes over
within a lease (3 s by default). `kill -9` a worker in the middle of a
task, and its attempts come back when their lease runs out (5 s) and
finish elsewhere. `kill -STOP` a worker for ten seconds, then
`kill -CONT` it: its work has already run elsewhere, and its log shows
its own attempts abandoned or their outcomes refused.

### Payloads

The built-in handler (`worker.Simulate`) reads the payload as an
instruction, so that every failure mode can be produced on demand:

| Payload | Behaviour |
|---|---|
| `sleep:250` | take 250 ms, then succeed |
| `flaky:2` | fail the first 2 attempts, then succeed (`flaky:2:50`: 50 ms each) |
| `fail` | fail every attempt: a poison message, dead-lettered after `max_attempts` (`fail:50`: 50 ms each) |
| `hang` | never finish, until the attempt timeout |
| anything else | take 400–1600 ms, then succeed |

Real work plugs in as a `worker.Handler`,
`func(ctx context.Context, t task.Task) (result string, err error)`,
passed to `worker.New`. It must return when `ctx` is done. Because
execution is at-least-once, it should be idempotent, or pass `t.Fence` on
to whatever it writes to, so that stale writes can be refused there too.

## API

| Method | Path | |
|---|---|---|
| `POST` | `/tasks` | Submit `{"name", "payload", "priority", "max_attempts"}`. `201` with the task. |
| `GET` | `/tasks?state=&limit=` | Tasks, newest first (default 500, at most 10000). |
| `GET` | `/tasks/{id}/status` | State, worker, attempts, fence, lease or retry deadline. |
| `GET` | `/tasks/{id}/result` | The outcome. `409` until the task is `COMPLETED` or `FAILED`. |
| `GET` | `/tasks/{id}/events` | The task's history. Outlives the task. |
| `POST` | `/tasks/{id}/retry` | Replay a dead letter with its attempts reset. `409` unless `FAILED`. |
| `DELETE` | `/tasks/{id}` | Forget a task. `204`. |
| `GET` | `/dead-letters` | Tasks that used every attempt. |
| `GET` | `/stats` | Task counts by state. |
| `GET` | `/workers` | Workers with state (`ALIVE`, `DEAD`, `LEFT`), load and last heartbeat. |
| `GET` | `/cluster` | The leader and epoch, the live coordinators, and which one answered. |
| `GET` `POST` | `/algorithm` | The cluster's scheduling algorithm: `roundrobin`, `priority` or `leastloaded`. |
| `GET` | `/healthz` | `200` with this coordinator's role, `503` if it cannot reach the store. |
| `GET` | `/` | An operations dashboard over the same endpoints. |

Errors are JSON, `{"error": "..."}`: `400` for a bad request, `404` for an
unknown task, `409` for a state conflict, `503` when the store is
unreachable.

## Configuration

| `coordinator` flag | Default | |
|---|---|---|
| `-store` | `memory` | `memory` or `postgres` |
| `-dsn` | `$DATABASE_URL` | PostgreSQL connection string |
| `-addr` | `:8080` | API and dashboard |
| `-workers` | `3` | workers embedded in this process (`0` for none) |
| `-algo` | | set the cluster's algorithm at start-up |
| `-lease` | `3s` | leadership lease; renewed every third of it |
| `-claim-timeout` | `2s` | how long a worker has to claim a dispatch |
| `-dead-after` | `3s` | heartbeat silence before a worker is marked `DEAD` |

| `worker` flag | Default | |
|---|---|---|
| `-dsn` | `$DATABASE_URL` | PostgreSQL connection string |
| `-id` | `host-pid` | reuse it across restarts to keep one registry entry |
| `-capacity` | `2` | attempts run at once |
| `-heartbeat` | `1s` | lease renewal interval |
| `-lease` | `5s` | run lease; at least two heartbeats |
| `-timeout` | `30s` | the longest one attempt may run |
| `-drain` | `10s` | how long `SIGTERM` waits for running attempts |

## Tests

```sh
go test ./...                                   # PostgreSQL tests skip without a database
export TEST_DATABASE_URL='postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable'
go test -race ./...                             # everything; each test gets a schema of its own
CHAOS=1 go test -v -timeout 5m ./test/chaos     # the chaos test (Linux or macOS)
DATABASE_URL=$TEST_DATABASE_URL scripts/benchmarks.sh
```

## Layout

```
cmd/coordinator        API, dashboard and leadership campaign; optional embedded workers
cmd/worker             a worker process
cmd/loadtest           protocol throughput and latency against PostgreSQL
cmd/bench              compares the scheduling algorithms through the API
internal/task          the Task entity and the states it moves through
internal/store         the Store contract; PostgreSQL and in-memory implementations; migrations
internal/coordinator   the leader's loop: campaign, dispatch, reap
internal/worker        claim, heartbeat, run, record; drain and self-fencing
internal/scheduler     round-robin, priority and least-loaded, as pure functions
internal/api           REST and the dashboard
internal/pgtest        a fresh PostgreSQL schema per test
test/chaos             the chaos test
docs                   design, benchmarks, queries over a live cluster
```

---

Phase 1, a single-process scheduler, was built to a course specification
from the Department of Computer Science, Chukwuemeka Odumegwu Ojukwu
University. Phase 2, the distributed design described here, departs from
that specification as [docs/design.md](docs/design.md#why-postgresql-rather-than-raft-and-valkey)
explains.
