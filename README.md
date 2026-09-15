# Distributed Task Scheduler — Phase 1

**Chukwuemeka Odumegwu Ojukwu University — Department of Computer Science**

A working single-coordinator task scheduler: clients submit tasks over REST, a
pluggable scheduling algorithm assigns each task to a worker, workers execute
them, and every task's state and result can be queried at any time.

It ships with a teaching dashboard: a guided lab of seven experiments that a
student runs against the live system to learn how task scheduling actually
behaves — including the parts that are trade-offs rather than answers.

This is **Phase 1** of a five-phase build. One process, one
command, no message broker and no Docker. It runs either with no dependencies
at all (`-store memory`) or against PostgreSQL (`-store postgres`), where task
state, the audit trail and the worker registry become durable and queryable.

---

## Run it

Build the coordinator once (`go build -o coordinator.exe ./cmd/coordinator`), then:

```powershell
.\coordinator.exe
```

Then open <http://localhost:8080> in your browser.

To stop it, press `Ctrl+C` in the window (or just close it).

### Options

```powershell
.\coordinator.exe -workers 5                 # bigger worker pool (default 3)
.\coordinator.exe -open=false                # do not launch a browser
.\coordinator.exe -algo leastloaded          # start on a different algorithm
.\coordinator.exe -addr :9000                # listen on a different port
.\coordinator.exe -store postgres            # use PostgreSQL (see below)
.\coordinator.exe -help                      # list every flag
```

### If the window closes immediately

The coordinator prints why it could not start, and writes the same message to
`coordinator-error.log` beside the executable. The `.bat` files hold the window
open on any failure, so the message is readable. The usual causes:

| What it says | What to do |
|---|---|
| `port :8080 is already in use` | Another coordinator is still running — close that window, or start this one with `-addr :8081` |
| `could not reach PostgreSQL` | Create the `scheduler` database in pgAdmin 4, check PostgreSQL is running, or fix the password in `run-postgres.bat` |
| `unknown algorithm` / `unknown store` | A typo in a flag |

The browser is only opened *after* the server is confirmed listening, so a
failed start-up leaves no dead tab behind.

---

## Running it with PostgreSQL

By default the coordinator keeps task state in memory, so it needs nothing
installed — but everything is lost when it stops. Point it at PostgreSQL and
the same program becomes durable, auditable and queryable.

### One-time setup in pgAdmin 4

1. Open pgAdmin 4 and connect to your local server.
2. Right-click **Databases → Create → Database…**, name it `scheduler`, save.

That is the whole setup. The coordinator creates its own tables, indexes and
views on start-up; there is no migration to run. (`docs/schema.sql` is the same
schema as a readable file, if you would rather create it by hand or show it to
someone.)

### Start it

```powershell
.\coordinator.exe -store postgres
```

It prints the store it connected to:

```
store:     postgres (scheduler@localhost:5432)
algorithm: roundrobin | workers: 3
dashboard: http://localhost:8080
```

If your `postgres` user has a different password, pass the connection string:

```powershell
.\coordinator.exe -store postgres -dsn "postgres://postgres:YOURPASSWORD@localhost:5432/scheduler?sslmode=disable"
```

or set `DATABASE_URL` once and drop the flag.

### What the database is doing

| Table | Job |
|---|---|
| `tasks` | The state store. One row per task, updated in place. |
| `task_events` | Append-only ledger: one row per state transition, never updated or deleted. |
| `workers` | Worker registry, with the heartbeat column Phase 3 will watch. |

Five views sit on top (`v_task_summary`, `v_worker_throughput`,
`v_algorithm_stats`, `v_algorithm_fairness`, `v_task_history`) and turn that
raw data into the measurements the report needs — how evenly each algorithm
spread the work, how long tasks waited, which worker did what.
`docs/demo-queries.sql` is a ready-to-run walkthrough of all of them, and
`docs/erd.png` is the entity-relationship diagram.

### The three things worth demonstrating

**Durability.** Submit a batch, close the coordinator window while it is still
working, start it again. Every task is still there, and the ones that were
mid-flight are picked up and finished. The log says so on start-up:
`recovered 6 task(s) left in flight by the previous run`.

**The audit trail.** Click any task in the dashboard to expand its history, then
run query 3 in `docs/demo-queries.sql` for the same trail in pgAdmin. Delete a
task and run query 11: the history is still there, because `task_events`
deliberately has no foreign key to `tasks` — a ledger has to outlive the row it
describes.

**Measured algorithm comparison.** Submit an equal batch under each of the three
algorithms, then run `SELECT * FROM v_algorithm_fairness;`. Round-robin is flat,
least-loaded is not, and that is the whole point of having both:

```
  algorithm  | worker_id | tasks | percent_of_batch
-------------+-----------+-------+------------------
 leastloaded | worker-1  |     6 |             46.2
 leastloaded | worker-2  |     4 |             30.8
 leastloaded | worker-3  |     3 |             23.1
 roundrobin  | worker-1  |     4 |             33.3
 roundrobin  | worker-2  |     4 |             33.3
 roundrobin  | worker-3  |     4 |             33.3
```

### Why a database at all, when the design says the state store is the Raft FSM

They answer different questions, and the boundary is where Phase 4 leaves it:

* The **Raft FSM** owns *what is true now* for tasks in flight. That is the
  state consensus has to be reached over, so it has to live in the replicated
  log — this is the point the report makes about not delegating consensus.
* **PostgreSQL** owns *what happened* and *how it performed*: the append-only
  ledger and the reporting views. Only the leader writes to it, it is never on
  the path of a scheduling decision, and the scheduler keeps running if it is
  down.

In Phase 1 there is no Raft yet, so the `tasks` table is doing both jobs. When
Raft arrives, the live map moves into the FSM and these tables keep the history
and the analytics. Nothing else in the code changes, because everything above
`internal/store` only ever sees the `Store` interface.

## Run it from source (needs Go 1.25+ from https://go.dev/dl/)

```powershell
go run ./cmd/coordinator
go test ./...            # the test suite
go test -race ./...      # the test suite, checked for data races
```

The PostgreSQL tests skip themselves unless a database is configured, so
`go test ./...` passes on any machine. To include them:

```powershell
$env:TEST_DATABASE_URL="postgres://postgres:postgres@localhost:5432/scheduler?sslmode=disable"
go test ./...
```

---

## Using the dashboard

The page at <http://localhost:8080> is served by the coordinator itself,
refreshes continuously, and is styled with the university's own design system
(the colours and typeface published on coou.edu.ng).

It is built to be **learned from**, not just watched. Press **Start here** in
the header and work through the Lab.

### The Lab — seven experiments

Each experiment asks a question, takes your prediction, runs real tasks
through the real scheduler, measures what actually happened, and explains it.
Nothing is scripted or faked: every number comes from the audit trail.

| # | Experiment | What it teaches |
|---|-----------|-----------------|
| 1 | One task, five states | The lifecycle, and that scheduling itself is nearly free |
| 2 | Round-robin is exactly fair | Fairness by construction — 12 tasks land 4 / 4 / 4, every time |
| 3 | Least-loaded is not fair, on purpose | Equal counts and zero idleness are different goals; you must choose |
| 4 | Priority reorders the queue — but only the queue | A scheduler cannot take back work already given to a worker |
| 5 | Backpressure: why the queue stays central | 20 tasks, 6 slots, 14 held back — and why holding them back is the point |
| 6 | Failure is an outcome, not an absence | FAILED is recorded, not retried — and what Phase 3 adds |
| 7 | Does the system remember? | Kill the coordinator mid-batch; see what PostgreSQL rescues |

Experiment 7 is the one to run twice: once with `-store memory` (nothing
survives) and once with `-store postgres` (everything does). Same code, same
experiment, opposite result — which is the clearest possible demonstration of
why the state store is a design decision and not an implementation detail.

### The rest of the page

* **The pipeline strip** — how a task travels, with live counts at each stage.
  Click any stage to read what it does.
* **Concepts** tab — eleven short explanations covering everything on screen,
  from what a task is to why the audit trail has no foreign key.
* **Activity** tab — every scheduling decision narrated in plain English as it
  happens: *"task-000031 → least-loaded: worker-2 held the fewest tasks"*.
  Nothing here is scripted; it is derived by watching the real state change.
* **Worker pool** — the two dots on each card are its two slots (one running,
  one queued). Watching them fill is watching backpressure happen.
* **Tasks** — click any row for its full audit trail. **✕** calls
  `DELETE /tasks/{id}`.
* **Submit work** — one task, or a batch of 12 (one of which fails on purpose).

### Using the university crest

The header carries a built-in COOU mark. To use the official crest instead,
point the coordinator at an image file:

```powershell
.\coordinator.exe -logo "C:\path\to\coou-logo.png"
```

---

## The REST API

| Method | Path                  | Purpose                                       |
|--------|-----------------------|-----------------------------------------------|
| POST   | `/tasks`              | Submit a task. Returns `201` and the task.     |
| GET    | `/tasks/{id}/status`  | Where the task is in its lifecycle.            |
| GET    | `/tasks/{id}/result`  | The outcome. `409` while the task is in flight.|
| DELETE | `/tasks/{id}`         | Forget the task. `204` on success.             |
| GET    | `/tasks/{id}/events`  | The task's audit trail. Outlives the task.     |
| GET    | `/recovery`           | What start-up rescued from the previous run.   |
| GET    | `/tasks`              | Every task (the dashboard reads this).         |
| GET    | `/workers`            | Worker states (the dashboard reads this).      |
| GET    | `/algorithm`          | The active algorithm and the available ones.   |
| POST   | `/algorithm`          | Switch the algorithm at runtime.               |
| GET    | `/healthz`            | Liveness check.                                |

In PowerShell use `curl.exe`, not `curl` — plain `curl` is an alias for
`Invoke-WebRequest` and takes different arguments.

```powershell
curl.exe -X POST localhost:8080/tasks -H "Content-Type: application/json" `
  -d "{\"name\":\"resize-image\",\"payload\":\"photo.jpg\",\"priority\":2}"

curl.exe localhost:8080/tasks/task-000001/status
curl.exe localhost:8080/tasks/task-000001/result
curl.exe -X DELETE localhost:8080/tasks/task-000001
```

---

## The task lifecycle

```
PENDING ──▶ DISPATCHED ──▶ RUNNING ──┬──▶ COMPLETED
                                     └──▶ FAILED
```

| State        | Meaning                                              |
|--------------|------------------------------------------------------|
| `PENDING`    | Accepted by the API, waiting for the scheduler.       |
| `DISPATCHED` | Assigned to a worker, queued behind its current task. |
| `RUNNING`    | The worker is executing it.                           |
| `COMPLETED`  | Finished; `result` is set.                            |
| `FAILED`     | Finished; `error` is set.                             |

## The three scheduling algorithms

A scheduling decision has two halves — which task runs next, and which worker
runs it. Each algorithm takes a position on one half:

| Algorithm     | Task chosen             | Worker chosen                       |
|---------------|-------------------------|-------------------------------------|
| `roundrobin`  | oldest pending          | strict rotation: task *N* → worker *N* mod *pool size* |
| `priority`    | highest `priority` value, ties by age | strict rotation      |
| `leastloaded` | oldest pending          | the worker holding the fewest tasks |

No algorithm gives work to a worker that is already at capacity (one task
running plus one queued); it waits instead. That is what keeps the backlog in
the coordinator, where `priority` can still reorder it — a scheduler that
pushes its whole queue into worker inboxes cannot reprioritise anything.

The trade-off is the point of having all three: `roundrobin` guarantees an
exactly equal share per worker but stalls behind a slow worker; `leastloaded`
never stalls but gives no fairness guarantee; `priority` changes what runs
first without changing where it runs.

---

## How the code is laid out

```
cmd/coordinator/main.go   flags, wiring, graceful shutdown
internal/task             the Task entity, its states, and the Event record
internal/store            the Store interface           ← Raft FSM in Phase 4
  store.go                  the contract both backends implement
  memory.go                 map behind a mutex; no setup, nothing survives
  postgres.go               three tables on pgx/v5; durable and queryable
  schema.sql                the schema, applied automatically on start-up
internal/scheduler        the Scheduler interface + the three algorithms
internal/worker           the worker pool and the dispatch loop ← Valkey Streams in Phase 2
internal/api              REST gateway + the embedded teaching dashboard
  dashboard.html            the UI: COOU design system, live pipeline,
                            7-experiment lab, concepts, activity feed
docs/                     schema.sql, demo-queries.sql, erd.png / erd.svg
```

The arrows mark the seams where later phases plug in: nothing outside
`internal/store` knows whether the store is a map or a database, and nothing
outside `internal/worker` knows a worker is a goroutine. That is why adding
PostgreSQL changed no scheduling code at all.

## What Phase 1 deliberately does not do

There is one coordinator, so there is nothing to elect a leader between, and
no Raft. Workers are goroutines inside that coordinator, so they cannot fail
independently of it and there is no failure detection yet — the `workers`
table has the heartbeat column, but nothing acts on a stale one. Tasks travel
to workers over a Go channel rather than a message broker. Those are Phases
2–5 of the build.
