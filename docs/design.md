# Design

A task scheduler in which any number of coordinators and workers, each a
process of its own, cooperate through one PostgreSQL database and nothing
else. One coordinator at a time leads: it decides which worker runs which
task, and takes work back from workers that stop. Every hand-off is a row
update carrying a lease and a fencing token, so a process that has been
replaced (crashed, paused, cut off) can never overwrite the work of the one
that replaced it, and recovery is a query rather than a guess.

## Guarantees

**Safety**, under any pattern of process crashes, pauses and partitions,
provided the database keeps what it has committed:

1. **One leader per term.** Leadership is a lease with an epoch. A
   scheduling write is refused unless it names the current epoch, and a
   takeover cannot complete while the old leader has a write in progress,
   so every write of a term is ordered before the next term begins.
2. **One outcome per task.** Each dispatch raises the task's fencing token.
   An outcome is recorded only if it quotes the current token, from the
   worker the task was dispatched to, while the task is running. A late
   result from an earlier dispatch is refused.
3. **No task is lost.** A task is either waiting, or held under a lease
   that the leader takes back when it runs out. A worker that dies holding
   work costs a lease's wait, not the work.

**Liveness**: while the database is up, at least one coordinator runs and
at least one worker has room, every task reaches `COMPLETED`, or `FAILED`
once it has used `max_attempts` attempts.

**Not guaranteed: exactly-once execution.** A worker paused past its lease
may finish an attempt that has already been handed to another worker, so
a handler can run more than once for the same task. Its outcome is refused,
but its side effects are its own. The fencing token travels with the task
(`task.Fence`), so a handler can fence its side effects the same way: pass
it to the system it writes to, and have that system reject lower tokens.

## Architecture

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

- **Coordinators** (`cmd/coordinator`) serve the REST API and dashboard, and
  campaign for the leadership lease. The leader dispatches pending work
  every tick and reaps expired leases. Followers serve the API and wait.
  A client may use any coordinator; a load balancer need not know which
  one leads.
- **Workers** (`cmd/worker`) register, claim what was dispatched to them,
  run each attempt under a lease they renew by heartbeat, and record the
  outcome. They accept no connections. Workers can also run inside a
  coordinator process (`-workers N`) for a single-binary setup.
- **PostgreSQL** holds every piece of shared state: tasks, their event
  ledger, the worker registry, the leadership lease and its history. All
  deadlines are computed with the database's `now()`. No process ever
  compares its clock with another's.

`internal/store` defines the contract (the `Store` interface) and two
implementations: PostgreSQL, and an in-memory one for a dependency-free
single process. A conformance suite runs every behaviour against both.

## Task lifecycle

```mermaid
stateDiagram-v2
    [*] --> PENDING: submitted
    PENDING --> DISPATCHED: leader assigns a worker, fence + 1
    DISPATCHED --> RUNNING: worker claims it, attempt + 1
    DISPATCHED --> PENDING: not claimed in time, or worker gone
    RUNNING --> COMPLETED: outcome under the current fence
    RUNNING --> PENDING: attempt failed or lease expired, attempts left
    RUNNING --> FAILED: attempt failed or lease expired, none left
    FAILED --> PENDING: client retries a dead letter
```

| Transition | Made by | Only if |
|---|---|---|
| `PENDING → DISPATCHED` | leader, in a batch | its term is current; the task is still pending and past its backoff; the worker is `ALIVE` |
| `DISPATCHED → RUNNING` | the worker it was dispatched to | it is still dispatched to that worker |
| `RUNNING → COMPLETED` | that worker | the fence, the worker and the state all still match |
| `RUNNING → PENDING / FAILED` (attempt failed) | that worker | as above; `FAILED` once `attempts = max_attempts` |
| `RUNNING → PENDING / FAILED` (lease expired) | leader, reaping | its term is current; the run lease has run out |
| `DISPATCHED → PENDING` | leader, reaping | the claim deadline passed, or the worker is not `ALIVE` |
| `DISPATCHED / RUNNING → PENDING` | the worker, leaving | it is shutting down; an interrupted attempt is refunded |
| `FAILED → PENDING` | client (`POST /tasks/{id}/retry`) | the task is `FAILED`; attempts reset |

The statement that makes a transition also appends its row to
`task_events`, the append-only ledger, with the fence of the dispatch it
belongs to and, for the leader's writes, the epoch of the term that made
it. The ledger has no foreign key to `tasks`, so a task's history outlives
the task.

## The protocol

### Leadership

A single-row table `leader` holds `(holder, epoch, expires_at)`. Every
coordinator runs `Lead` every lease/3: one `UPDATE … WHERE holder = me OR
expires_at <= now()`. It renews a lease it holds, or takes one that has run
out. The epoch rises whenever the lease had lapsed, even when the same
coordinator takes it back, because anything it did under the old epoch may
already have been refused. Two coordinators racing for an expired lease
both match the `WHERE`; the second waits on the row lock, re-reads the row,
finds it held, and updates nothing. Each term is also recorded in
`leader_terms` (primary key: epoch).

Every scheduling transaction (dispatch and reap) begins with `checkTerm`:

```sql
SELECT true FROM leader
WHERE holder = $me AND epoch = $epoch AND expires_at > now()
FOR SHARE
```

The share lock is held until the transaction ends. That one statement is
the leader fence; see [Fencing leaders](#fencing-leaders).

The leader also keeps a local deadline: the time it *sent* its last
successful renewal, plus the lease. It stops acting at that deadline even if
it has heard nothing, and steps down at once if the store refuses a write.
Both are optimisations; the store's refusal is the guarantee.

### Dispatch and claim

Every tick (25 ms, or at once when a [wake-up](#wake-ups) says a task
arrived or a slot freed), the leader reads up to 512 dispatchable tasks and the live workers
with their load, lets the scheduling algorithm plan a batch that fills
every free slot, and applies the whole batch in one statement. Each
applied assignment raises the task's `fence` by one and sets a **claim
deadline** (`lease_expires_at`, default 2 s). Assignments whose task is no
longer pending, or whose worker is no longer `ALIVE`, are skipped.

The worker claims what was dispatched to it, up to its free capacity, with
`FOR UPDATE SKIP LOCKED`. A claim raises `attempts` and replaces the claim
deadline with a **run lease** (default 5 s). Attempts are counted on
claim, not dispatch, so a dispatch nobody started costs the task nothing.

The algorithms (`roundrobin`, `priority`, `leastloaded`) are pure functions
over a snapshot; `scheduler.Plan` applies one repeatedly until no worker has
room. The choice is cluster-wide (it lives in the `leader` row), so a new
leader inherits it.

### Leases and heartbeats

Each worker heartbeats every second: one transaction stamps its
`last_heartbeat` and renews the run lease of every attempt it holds,
matched on `(task id, fence, worker, RUNNING)`. Anything that does not
match is reported back as lost, and the worker cancels that attempt.

If heartbeats fail for a full lease, the worker assumes every lease it
holds has run out: it cancels all running attempts and claims nothing more
until a heartbeat succeeds again. By then the leader may have handed the
work on, and running it twice is worse than running it late.

### Recording an outcome

`Complete` and `Fail` are single statements that match on the fence, the
worker and the `RUNNING` state. Zero rows matched means the lease was lost,
and the worker discards the outcome. An outcome that arrives after its
lease ran out but before the reaper took the task back is still accepted:
the fence, not the clock, decides who may record.

A failed attempt goes back to `PENDING` with a backoff while attempts
remain, and to `FAILED` (the dead-letter set) when none do. Attempts that
time out (`-timeout`, default 30 s) or panic are failures like any other.

### Recovery: the reaper

Every 250 ms the leader runs one transaction, under its term, that:

1. marks `DEAD` every `ALIVE` worker silent for longer than `-dead-after`
   (default 3 s);
2. returns to `PENDING` every dispatch whose claim deadline passed or whose
   worker is not `ALIVE` (no attempt charged);
3. retries, after a backoff, every running attempt whose lease ran out, or
   dead-letters it if it was the last attempt.

It takes rows `FOR UPDATE SKIP LOCKED`, in id order: a task a worker is
completing or renewing at that moment is left for the next pass, so the
reaper never waits on a worker and cannot deadlock with one. `DEAD` is a
suspicion, not a verdict: a worker that heartbeats again becomes `ALIVE`,
and each task it held is protected by its own lease, not by this flag.

### Retries, backoff and dead letters

Backoff is exponential with full jitter: a uniformly random delay in
`[0, min(cap, base · 2^(attempts−1))]`, default base 500 ms and cap 30 s,
computed in SQL (`retry_delay`) and stored as `retry_at`. Spreading retries
over the whole window keeps a burst of failures from returning as a burst
of retries. Each task carries its own `max_attempts` (default 3, at most
100). Dead letters are listed at `GET /dead-letters` and the
`v_dead_letters` view, and replayed with `POST /tasks/{id}/retry`.

### Shutdown

On SIGTERM a worker stops claiming, gives running attempts `-drain`
(default 10 s) to finish, cancels the rest, and then `Leave`s: it marks
itself `LEFT` and returns everything it still holds to `PENDING` at once,
refunding any interrupted attempt, since the interruption was not the
task's fault. A coordinator that is shutting down resigns its lease, so a
follower takes over on its next campaign instead of waiting the lease out.
SIGKILL is the crash case, and is what the leases are for.

### Wake-ups

Polling alone puts a floor under latency, so the store also pushes. A
write that makes work available (a submission, an outcome, a worker
arriving or leaving) wakes the leader on `<schema>.change`, and a dispatch
wakes each worker it dispatched to on `<schema>.dispatch`, with the
worker's ID as the payload. One hijacked connection per process listens,
and reconnects if dropped, waking everyone once after each (re)connect to
cover anything sent while it was down. Polling stays as the backstop, so a
lost notification costs one tick, never correctness.

The notifications are **not** sent from inside the writes. PostgreSQL
orders notifications by serialising the commits of the transactions that
send them: each takes a database-wide lock before its commit record and
holds it until the record is flushed to disk. With `pg_notify` inside
every submit, dispatch and outcome, those commits queued for that lock one
flush at a time and could never share a flush. That was the throughput
ceiling, not the disk. Instead, each write drops its wake-ups into an
in-process outbox after it commits. A notifier goroutine sends whatever
has collected in one statement, with `synchronous_commit` off for that
statement alone, so the lock is held for no flush at all. Repeated
wake-ups collapse into one. [docs/benchmarks.md](benchmarks.md) measures
both the latency that wake-ups buy and what moving them out of the commit
path was worth.

## Why it is correct

### Fencing workers

```mermaid
sequenceDiagram
    participant L as leader
    participant DB as PostgreSQL
    participant A as worker A
    participant B as worker B
    L->>DB: dispatch task to A (fence 1)
    A->>DB: claim (attempt 1, run lease 5s)
    Note over A: paused (GC, SIGSTOP, partition)
    L->>DB: reap: lease expired, back to PENDING after backoff
    L->>DB: dispatch task to B (fence 2)
    B->>DB: claim, run, complete with fence 2
    Note over A: resumes, finishes attempt 1
    A->>DB: complete with fence 1
    DB-->>A: no row matches, outcome discarded
```

The fence rises on every dispatch and never falls, so a dispatch that has
been superseded can never record. Two more matches close the gaps the
fence leaves open:

- **The state must be `RUNNING`.** Between the reaper taking a task back
  and its next dispatch, the fence has not moved yet. Without this match, a
  late outcome in that window would still count.
- **The worker must be the one the task was dispatched to.** A worker
  cannot record for a task it was never given. The reverse case needs the
  fence: a worker that restarts under the same ID and is dispatched the
  same task again shares that ID with its earlier incarnation, and only the
  fence tells their outcomes apart. The conformance suite tests exactly
  that case.

The heartbeat renews only on the same match, so a zombie cannot keep a
lease alive either.

### Fencing leaders

```mermaid
sequenceDiagram
    participant A as coordinator A, epoch 7
    participant DB as PostgreSQL
    participant B as coordinator B
    A->>DB: BEGIN, checkTerm(7) FOR SHARE
    Note over A: lease runs out mid-transaction
    B->>DB: Lead: lease expired, UPDATE leader
    Note over DB: B waits for A's share lock
    A->>DB: dispatch batch, COMMIT
    DB-->>B: epoch 8 is B's
    A->>DB: BEGIN, checkTerm(7)
    DB-->>A: no row, ErrNotLeader, A steps down
```

The argument has two halves:

- **A deposed leader cannot start a write.** `checkTerm` requires the
  current holder, the current epoch and an unexpired lease. After B's
  takeover, A's epoch no longer matches.
- **A deposed leader cannot finish a write after the takeover.** A write
  that passed `checkTerm` holds a share lock on the leader row until it
  commits. Taking over is an `UPDATE` of that row, which must wait for the
  lock. So every write of term 7 commits before term 8 begins, and term 8's
  first read sees all of them.

`leader_terms` records each term's start and end, and every scheduling
event records its epoch, so the chaos test checks the result from the data:
terms never overlap, and every scheduling write fell inside the term that
made it.

### Clocks

Every lease is a timestamp written and compared by the database's `now()`,
so correctness needs no clock synchronisation between processes. Local
timers are used for one thing only, *giving up early*: the leader stops
acting at "renewal sent + lease", and a worker abandons its attempts at
"last successful heartbeat sent + lease". Both are measured from before the
request left, so they expire no later than the database's lease, assuming
only that clocks run at about the same rate. A process that gives up late
(a slow clock, a pause) is still refused by the database. Giving up early
only reduces how often work runs twice.

### Paused transactions

A process that stops in the middle of a transaction cannot end it, and its
locks would outlive it: a leader paused inside a scheduling transaction
would hold the leader row and block every takeover, and a worker paused
inside a heartbeat would hide its tasks from the reaper, which skips locked
rows. Every transaction here is a few statements sent back to back, so the
store sets `idle_in_transaction_session_timeout` to its own 5 s operation
timeout, and the server ends (and rolls back) any transaction left idle
longer. A pause can therefore delay a takeover by at most that bound.
`TestAPausedTransactionCannotBlockATakeover` checks it.

## Failure modes

| Failure | Detected by | Recovery | Attempt charged |
|---|---|---|---|
| Worker crashes (SIGKILL, host loss) | heartbeats stop | running attempts: lease expires (≤ 5 s), retried after backoff. Unclaimed dispatches: returned when the worker is marked `DEAD` (≤ 3 s) or its claim deadline passes (2 s) | yes, for running attempts |
| Worker paused or cut off from the database | its own heartbeat failures | it abandons its attempts after one lease. The leader reclaims the work as above. Anything it reports later is refused by the fence | yes |
| Worker shuts down (SIGTERM) | itself | drains, then hands back everything at once | no |
| Attempt hangs | attempt timeout (30 s) | recorded as a failure; retried or dead-lettered | yes |
| Handler panics | `recover` in the worker | recorded as a failure | yes |
| Poison task | fails every attempt | dead-lettered after `max_attempts`; replayable | — |
| Leader crashes | its lease stops being renewed | a follower takes over within lease + campaign interval (≤ 4 s) | no |
| Leader paused or cut off | its local deadline; the store's refusal | stops acting; a follower takes over; its late writes are refused | no |
| Leader shuts down | itself | resigns; a follower takes over on its next campaign (≤ 1 s) | no |
| Process paused mid-transaction | `idle_in_transaction_session_timeout` | the server rolls the transaction back after 5 s, releasing its locks | — |
| Wake-up lost (sender died after its commit, listener reconnecting) | nothing needs to | polling backstop (25 ms); everyone is woken after each reconnect | — |
| Database unreachable | every call fails | no progress anywhere; workers self-fence; the API answers 503; leases resume from the database's clock when it returns | possibly, for attempts whose lease ran out |

The bounds above are the defaults. The chaos test runs with shorter ones
(coordinator lease 1 s, campaigns every 333 ms, worker lease 600 ms,
heartbeat 100 ms). In three consecutive runs, each new term began a median
of 62–91 ms, and at most 271 ms, after the previous lease ended. After a
leader crash, its lease has to run out first, which adds up to one lease
before that.

## Why PostgreSQL rather than Raft and Valkey

The course specification behind Phase 1 called for Raft among the
coordinators and Valkey Streams between coordinators and workers. Phase 2
replaces both with the database the system already had, for three reasons:

- **The hard parts become primitives.** Leader election is a conditional
  `UPDATE` of one row. Fencing is a column comparison. Work distribution
  is `FOR UPDATE SKIP LOCKED`. Recovery is a query over leases. Each
  hand-off and its audit record commit together in one transaction. With
  Raft and a stream, the same guarantees need a replicated log, snapshots,
  membership changes and consumer-group acknowledgements, and the state
  still has to be reconciled with a durable store for reporting.
- **One source of truth.** Every invariant the chaos test checks is a SQL
  query over the same tables the scheduler runs on. Nothing needs to be
  reconciled across systems.
- **The ceiling is well above the need.** On a two-core laptop where
  PostgreSQL shares the CPU with every process, the scheduler sustains
  about 380 tasks/s with durable commits and about 600 without
  ([benchmarks](benchmarks.md)). The limits are measured and understood:
  WAL flushes in the first case, the CPU in the second. River, Oban and
  Graphile Worker make the same choice.

What it costs: the database is the single point of failure. Running it
highly available is a database problem with known answers, but one
condition matters for correctness. A failover must not lose committed
transactions, or fences and epochs could go backwards. Use synchronous
replication, or a managed failover that guarantees it. Raft would be the
right call if the scheduler had to keep running without its database, or
needed more commits per second than one primary can make.

## Limits

- **At-least-once execution.** See [Guarantees](#guarantees). Handlers
  should be idempotent, or fence their side effects with `task.Fence`.
- **No idempotency key on submission.** A client that retries a
  `POST /tasks` after a timeout may create the task twice.
- **A handler that ignores its context keeps its slot.** Go cannot stop a
  goroutine. The attempt's outcome is still fenced, but the slot stays busy
  until the handler returns. Hard isolation would need a process per
  attempt.
- **Round-robin's rotation is per term.** A new leader starts a fresh
  rotation, so the strict 1-in-N share holds within a term, not across a
  failover.
- **Wake-ups are best-effort.** They are sent after the write commits, so
  a process that dies in between loses them, and the recipient finds the
  work at its next poll (25 ms).
- **Throughput is bounded by commits.** A task costs between 2.4 and 4
  transactions (one each to submit and record it, plus a share of a
  dispatch and a claim, which batch more under load). On the benchmark
  laptop, durable throughput levels off near 380 tasks/s, with backends
  mostly waiting on group-committed WAL flushes. Recording outcomes in
  batches, dispatching ahead of free slots, or `synchronous_commit = off`
  where losing the last few hundred milliseconds of writes in a crash is
  acceptable, would raise it further.

## Data model

```mermaid
erDiagram
    workers ||--o{ tasks : holds
    tasks ||..o{ task_events : "history, no FK"
    leader_terms ||..o{ task_events : "epoch of leader writes"
    leader ||..|| leader_terms : "current term"
    tasks {
        text id PK
        bigint seq UK
        text state
        text worker_id FK
        int attempts
        int max_attempts
        bigint fence
        timestamptz lease_expires_at
        timestamptz retry_at
        text result
        text error
        text last_error
    }
    task_events {
        bigserial id PK
        text task_id
        text from_state
        text to_state
        text worker_id
        bigint fence
        bigint epoch
        text detail
        timestamptz at
    }
    workers {
        text id PK
        int capacity
        text state
        timestamptz last_heartbeat
    }
    leader {
        bool id PK
        text holder
        bigint epoch
        timestamptz expires_at
        text algorithm
    }
    leader_terms {
        bigint epoch PK
        text holder
        timestamptz began_at
        timestamptz expires_at
        bool resigned
    }
    coordinators {
        text id PK
        text addr
        timestamptz last_seen
    }
```

The schema enforces the model, not just the code. CHECK constraints
require that a task is held (`DISPATCHED` or `RUNNING`) exactly when it has
a lease, that a held task names its worker, that a pending task does not,
that `retry_at` is set only while pending, that `attempts` never exceeds
`max_attempts`, and that an outcome matches its state. Migrations live in
`internal/store/migrations`, run under an advisory lock, and are recorded
in `schema_migrations`. `0002` adopts a Phase 1 database in place. Reporting
views: `v_task_summary`, `v_task_history`, `v_worker_throughput`,
`v_algorithm_stats`, `v_algorithm_fairness`, `v_dead_letters`,
`v_recoveries`, `v_leader_terms`; [demo-queries.sql](demo-queries.sql)
walks through them.

## How it is tested

- **Conformance suite** (`internal/store`): every behaviour of the `Store`
  contract, run against both the memory and PostgreSQL stores in parallel,
  each PostgreSQL test in a schema of its own. It covers leadership races,
  deposed and re-elected leaders, zombie workers under the same ID,
  heartbeat renewal, unclaimed dispatches, retry and dead-letter paths,
  refunds on leave, concurrent creates, and racing outcomes.
- **PostgreSQL-only tests**: concurrent migrations, adopting a Phase 1
  database, sixteen constraint violations, the lock ordering behind the
  leader fence, the paused-transaction bound, term history, the backoff
  function's ceiling, and every statement in
  [demo-queries.sql](demo-queries.sql), whose correctness checks must
  find nothing.
- **Deliberate bugs**: each guard above was removed by hand, one at a time,
  to confirm a test fails: the fence check on outcomes, the epoch in
  `checkTerm`, the fence match in heartbeats, the `WHERE` in `Lead`, the
  `ALIVE` check on dispatch, the refund on leave, and the reaper.
- **Process tests**: workers (capacity, panics, timeouts, lost leases,
  self-fencing when cut off, drain) and coordinators (failover, capacity,
  reaping, a partitioned leader is fenced) over a store wrapper that can
  be partitioned on demand.
- **Chaos test** (`test/chaos`, `CHAOS=1`): three coordinators and four
  worker processes, built from the real binaries, run 800 tasks while
  processes are killed, terminated and paused at random for 20 s. Then it
  checks from the database alone that every task reached the outcome its
  payload calls for, that every history is one unbroken path with one
  outcome, that fences rise by one per dispatch and the outcome carries the
  last, that terms never overlap, and that every scheduling write fell
  inside its term. It fails if the run was too gentle to prove anything.
- **CI** runs gofmt, `go vet`, staticcheck and `go test -race` against
  PostgreSQL 18, then the chaos test.
