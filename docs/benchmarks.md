# Benchmarks

What these numbers are for: to find where the design stops scaling on
modest hardware, and why. They are not a capacity plan. Everything,
PostgreSQL included, shares one two-core laptop, so the absolute figures
are a floor. What carries over to other hardware is the shape of the
curves and the reasons behind it.

## Setup

| | |
|---|---|
| CPU | Intel Core i5-7300U: 2 cores, 4 threads (a 2017 laptop part) |
| Memory | 15.5 GB available to WSL2 |
| OS | Windows 11 host; Ubuntu on WSL2, kernel 6.18.58.1-microsoft-standard-WSL2 |
| Disk | WSL2's virtual ext4 disk, a file on the host's NVMe SSD |
| PostgreSQL | 18.7, default settings (`fsync` and `synchronous_commit` on) apart from `max_connections = 200` |
| Go | 1.27.5 |

**Method.** [`cmd/loadtest`](../cmd/loadtest/main.go) creates a fresh
schema, starts a coordinator and N workers in one process, submits a batch
of tasks, waits for every one to finish, and drops the schema. Each worker
has its own store, connection pool and listener, as a separate process
would. In-process workers make the same database calls as separate
processes; there is no other channel between a worker and the coordinator.
Timings come from the database's own timestamps (`created_at`,
`started_at`, `finished_at`), so every figure is measured on one clock and
includes every round trip the protocol makes.

- **tasks/s**: tasks ÷ (last finish − first submission).
- **wait**: submission to the start of the attempt.
- **end-to-end**: submission to the recorded outcome.
- **commits/task**: transactions on each task's own path, counted from
  the event ledger. That is one to submit, one to record the outcome, and
  a share of a dispatch and a claim, which batch many tasks under load.
  Heartbeats and reaping are periodic and not included.
- Each row is the **median of 3 runs**: by throughput for saturation runs,
  by end-to-end p99 for fixed-rate runs. **range** is the spread of that
  figure across the three.
- **Durable** runs use the server's settings. **Non-durable** runs set
  `synchronous_commit = off` for the benchmark's own sessions, so commits
  stop waiting for the WAL flush. That takes the disk out of the
  measurement and shows what the rest of the system can do.
- `sleep:0` tasks do no work, so they measure the scheduler itself.
  `sleep:50` tasks take 50 ms each.

**Reproduce.** About 25 minutes, against any PostgreSQL server. Each run
works in a schema of its own. On the database host, `PGDATA` adds the
disk measurement in section 0.

```sh
DATABASE_URL='postgres://…' PGDATA=/path/to/data scripts/benchmarks.sh
```

## Results

The full output of the run these tables come from is
[at the end](#raw-output).

### 0. The disk

Synchronous 8 kB writes over a preallocated file, as the WAL does them:
**2,226, 3,614 and 2,876 per second** in three runs, so about 0.35 ms per
flush. Keep that number in mind for section 4.

### 1. Latency under a steady load

100 no-op tasks per second, 4 workers × 4 slots: well under capacity, so
these figures are the protocol's own latency, not queueing.

| Wake-ups | Commits | End-to-end p50 | p95 | p99 | p99 range |
|---|---|--:|--:|--:|--:|
| `LISTEN/NOTIFY` | durable | **14 ms** | **66 ms** | **108 ms** | 95–152 ms |
| `LISTEN/NOTIFY` | non-durable | 6 ms | 20 ms | 40 ms | 39–50 ms |
| polling only | durable | 43 ms | 100 ms | 176 ms | 136–213 ms |
| polling only | non-durable | 29 ms | 45 ms | 53 ms | 52–54 ms |

- **Wake-ups take 3–5× off the median.** With polling alone, a task
  waits on average half a dispatch tick and half a worker poll (25 ms
  each) before anything happens. A wake-up starts the next step as soon as
  the previous one commits.
- **The tail is the commit.** The same configuration with commits that
  do not wait for the WAL flush has a p99 of 40 ms rather than 108 ms. The
  difference is time spent waiting on the disk, on a path with three to
  four commits per task: submit, dispatch, claim and outcome. At this rate
  batches are small (3.9 commits per task), so little of that cost is
  shared.

### 2. Throughput ceiling

No-op tasks, 2,000 per run, submitted as fast as possible. Each worker
runs 4 at once.

| Workers | Slots | Durable tasks/s | range | commits/task | Non-durable tasks/s | range | commits/task |
|--:|--:|--:|--:|--:|--:|--:|--:|
| 1 | 4 | 154 | 145–155 | 2.79 | 299 | 279–342 | 2.57 |
| 2 | 8 | 220 | 196–222 | 2.59 | 459 | 424–477 | 2.48 |
| 4 | 16 | 326 | 294–355 | 2.47 | 571 | 493–634 | 2.43 |
| 8 | 32 | **380** | 345–404 | 2.36 | **603** | 457–677 | 2.40 |

- **Commits per task fall under load** (2.8 → 2.4), because dispatches
  and claims cover more tasks per transaction as the queue deepens. The
  floor is 2, one to submit and one to record the outcome.
- **Durable throughput is commit latency, not disk bandwidth.** At 8
  workers it makes about 900 commits a second, under a third of what the
  disk can flush, and concurrent commits can share a flush anyway. But each
  worker's claim-and-complete loop, and the leader's dispatch loop, wait
  for one commit at a time. Without that wait, throughput doubles at 1
  worker and rises by 60% at 8.
- **Non-durable throughput levels off near 600 tasks/s** because the two
  CPU cores are shared by PostgreSQL, the coordinator, every worker and
  the load generator. A sample from the middle of a saturated non-durable
  run shows it. The CPU is 70–84% busy, with 14 to 28 runnable threads for
  4 hardware threads and no I/O wait. Active backends are on the CPU (59%
  of samples) or contending for the same hot pages
  (`LWLock:BufferContent`, 29%).

### 3. Scaling with real work

The same, with each task taking 50 ms. A worker's 4 slots can then finish
at most 80 tasks a second, so the slot ceiling is 80 × workers.

| Workers | Slot ceiling | Durable tasks/s | % of ceiling | Non-durable tasks/s | % of ceiling |
|--:|--:|--:|--:|--:|--:|
| 1 | 80 | 51 | 64% | 58 | 73% |
| 2 | 160 | 93 | 58% | 107 | 67% |
| 4 | 320 | 162 | 51% | 190 | 59% |
| 8 | 640 | 282 | 44% | 296 | 46% |

- **The hand-off costs about 28 ms a task** (19 ms without durable
  commits). At 1 worker, each slot turns over every 78 ms, not 50. A slot
  that frees up waits for the outcome's commit, the leader's dispatch and
  the worker's claim before it is busy again. That is the price of keeping
  the backlog with the coordinator, where `priority` can still reorder it,
  rather than queued ahead on workers. Dispatching one task ahead per slot
  would hide the hand-off, at the cost of choosing that task one task
  earlier.
- **Throughput keeps rising with workers**, if less than in proportion:
  51 → 282 tasks/s is 5.5× for 8× the workers. At 8 workers durable and
  non-durable converge (282 and 296), so the disk has stopped mattering,
  and the shared CPU sets the limit, as in section 2.

### 4. What set the ceiling, and the fix

The first version of these benchmarks found a durable ceiling near 200
tasks/s that hardly moved between 4 and 8 workers, with half the CPU idle.
The obvious suspect was the disk, and the numbers ruled it out: it flushes
about 2,900 times a second (section 0), while the scheduler was committing
fewer than 500 times a second. Sampling what the database backends were
waiting on settled it:

| During a saturated durable run, 8 workers | Before | After |
|---|--:|--:|
| Throughput (one run, 4,000 tasks) | 191 tasks/s | 372 tasks/s |
| Active backends, on average | 12.4 | 7.5 |
| … waiting on `Lock:object` (NOTIFY's commit lock) | **79.8%** | 1.6% |
| … waiting on a WAL flush (`LWLock:WALWrite`, `IO:WalSync`) | 8.0% | **78.0%** |
| … on the CPU | 5.6% | 16.4% |
| CPU idle, I/O wait (`vmstat`, 5 s) | 40–50%, 12–16% | 28–44%, 10–15% |

PostgreSQL delivers notifications in commit order by serialising the
commits of the transactions that send them: each takes a database-wide
lock (`Lock:object`) before writing its commit record, and holds it until
the record has been flushed. Every submit, dispatch and outcome called
`pg_notify` inside its own transaction, so they queued for that lock
behind each other, one disk flush each, and could never share one. That
was the ceiling.

The fix ([28d0554](https://github.com/kachicelestine/task-scheduler-go/commit/28d0554))
keeps the wake-ups but moves them off the commit path. A write drops its
wake-ups into an in-process outbox after it commits, and a notifier sends
whatever has collected in one statement with `synchronous_commit` off for
that statement alone. A notification needs no durability, so the lock is
held for no flush at all. Afterwards, backends wait on `LWLock:WALWrite`:
they are waiting for a flush that another backend has already started,
and that will usually cover their own commit too. That is group commit
doing its job, which the notifications had been preventing.

The same comparison as throughput, with the builds run back to back in one
session (durable, no-op tasks, median of 3, range in brackets). The middle
row is a diagnostic build with `pg_notify` replaced by a no-op. It shows
how much of the gap the notifications explained, and that the outbox
recovers nearly all of it.

| Build | Polling only, 4 workers | 8 workers | Wake-ups, 4 workers | 8 workers |
|---|--:|--:|--:|--:|
| Before: notifications inside the writes ([31da383](https://github.com/kachicelestine/task-scheduler-go/commit/31da383)) | 183 (162–185) | 209 (194–215) | 191 (178–197) | 177 (158–183) |
| Diagnostic: no notifications at all | 268 (268–277) | 451 (436–485) | | |
| After: the outbox ([28d0554](https://github.com/kachicelestine/task-scheduler-go/commit/28d0554)) | 268 (261–274) | **403** (397–429) | 269 (173–341) | **319** (318–395) |

At a steady 100 tasks/s (durable, wake-ups, 4 workers), end-to-end
p50 / p95 / p99 went from 29 / 245 / 355 ms to 28 / 103 / 194 ms in that
session. The median was never the problem; the tail was commits waiting in
line.

Two more things this table shows:

- **At saturation, wake-ups cost throughput** (403 polling against 319
  with wake-ups, 8 workers). There is always work waiting, so nothing
  needs waking, and on a CPU this busy the extra statements and listener
  traffic are pure overhead. Wake-ups exist for the latency of section 1,
  where the system is not saturated.
- **Absolute figures drift between sessions** on this machine by up to
  about 20%. The same build and settings measured 380 tasks/s in section 2
  and 319 here. Compare rows within one table, where the builds ran back
  to back.

To repeat the comparison:

```sh
git worktree add ../before 31da383
(cd ../before && go build -o /tmp/lt-before ./cmd/loadtest)
go build -o /tmp/lt-after ./cmd/loadtest
for lt in /tmp/lt-before /tmp/lt-after; do
  $lt -dsn "$DATABASE_URL" -repeat 3 -wake=false -payload sleep:0 -tasks 2000 -workers 4,8
done
```

The wait events came from sampling this query every 100 ms, 50 times, in
the middle of a run:

```sql
SELECT coalesce(wait_event_type || ':' || wait_event, 'CPU'), count(*)
FROM   pg_stat_activity
WHERE  state = 'active' AND backend_type = 'client backend' AND pid <> pg_backend_pid()
GROUP  BY 1;
```

### What would raise it further

- **Fewer commits per task.** A worker could record several outcomes in
  one transaction, and the floor of 2 commits per task would fall towards
  1.
- **Hiding the hand-off.** Dispatching one task ahead per slot would take
  the ~28 ms hand-off of section 3 off the critical path, at the cost of
  choosing that task one task earlier.
- **Hardware.** A database on its own cores, with a disk that flushes
  faster (server SSDs with power-loss protection acknowledge a flush from
  their cache), moves both ceilings. Neither figure here is a property of
  the design.
- **`synchronous_commit = off`**, where losing the last few hundred
  milliseconds of commits in a database crash is acceptable. Section 2
  measures what that is worth.

## Raw output

The matrix, as `scripts/benchmarks.sh` printed it for the tables above:

<details>
<summary>scripts/benchmarks.sh</summary>

```
## 0. Synchronous 8 kB writes per second on the database's disk
2000 writes in 0.90 s: 2226 per second
2000 writes in 0.55 s: 3614 per second
2000 writes in 0.70 s: 2876 per second

## 1. Latency under a steady 100 tasks/s (4 workers x 4 slots, no-op tasks)
$ loadtest  -wake=true -payload sleep:0 -tasks 1500 -workers 4 -rate 100
payload sleep:0, 1500 tasks per run submitted at 100/s, capacity 4 per worker, LISTEN/NOTIFY wake-ups, polling as backstop, durable commits; median of 3 runs by end-to-end p99, range across runs

| workers | slots | tasks/s | range | commits/task | wait p50 | wait p95 | wait p99 | end-to-end p50 | p95 | p99 |
|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| 4 | 16 | 100 | 95 ms–152 ms | 3.87 | 10 ms | 49 ms | 86 ms | 14 ms | 66 ms | 108 ms |

$ loadtest  -wake=true -payload sleep:0 -tasks 1500 -workers 4 -rate 100
payload sleep:0, 1500 tasks per run submitted at 100/s, capacity 4 per worker, LISTEN/NOTIFY wake-ups, polling as backstop, synchronous_commit=off; median of 3 runs by end-to-end p99, range across runs

| workers | slots | tasks/s | range | commits/task | wait p50 | wait p95 | wait p99 | end-to-end p50 | p95 | p99 |
|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| 4 | 16 | 100 | 39 ms–50 ms | 3.96 | 5 ms | 17 ms | 32 ms | 6 ms | 20 ms | 40 ms |

$ loadtest  -wake=false -payload sleep:0 -tasks 1500 -workers 4 -rate 100
payload sleep:0, 1500 tasks per run submitted at 100/s, capacity 4 per worker, polling only, durable commits; median of 3 runs by end-to-end p99, range across runs

| workers | slots | tasks/s | range | commits/task | wait p50 | wait p95 | wait p99 | end-to-end p50 | p95 | p99 |
|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| 4 | 16 | 100 | 136 ms–213 ms | 3.33 | 38 ms | 80 ms | 139 ms | 43 ms | 100 ms | 176 ms |

$ loadtest  -wake=false -payload sleep:0 -tasks 1500 -workers 4 -rate 100
payload sleep:0, 1500 tasks per run submitted at 100/s, capacity 4 per worker, polling only, synchronous_commit=off; median of 3 runs by end-to-end p99, range across runs

| workers | slots | tasks/s | range | commits/task | wait p50 | wait p95 | wait p99 | end-to-end p50 | p95 | p99 |
|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| 4 | 16 | 100 | 52 ms–54 ms | 3.38 | 28 ms | 43 ms | 50 ms | 29 ms | 45 ms | 53 ms |

## 2. Throughput ceiling (no-op tasks, submitted as fast as possible)
$ loadtest  -payload sleep:0 -tasks 2000 -workers 1,2,4,8
payload sleep:0, 2000 tasks per run submitted as fast as possible, capacity 4 per worker, LISTEN/NOTIFY wake-ups, polling as backstop, durable commits; median of 3 runs by throughput, range across runs

| workers | slots | tasks/s | range | commits/task | wait p50 | wait p95 | wait p99 | end-to-end p50 | p95 | p99 |
|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| 1 | 4 | 154 | 145–155 | 2.79 | 6374 ms | 9871 ms | 10059 ms | 6377 ms | 9874 ms | 10061 ms |
| 2 | 8 | 220 | 196–222 | 2.59 | 4230 ms | 5610 ms | 5649 ms | 4235 ms | 5614 ms | 5653 ms |
| 4 | 16 | 326 | 294–355 | 2.47 | 2208 ms | 2948 ms | 2955 ms | 2228 ms | 2953 ms | 2959 ms |
| 8 | 32 | 380 | 345–404 | 2.36 | 868 ms | 1423 ms | 1472 ms | 884 ms | 1445 ms | 1489 ms |

$ loadtest  -payload sleep:0 -tasks 2000 -workers 1,2,4,8
payload sleep:0, 2000 tasks per run submitted as fast as possible, capacity 4 per worker, LISTEN/NOTIFY wake-ups, polling as backstop, synchronous_commit=off; median of 3 runs by throughput, range across runs

| workers | slots | tasks/s | range | commits/task | wait p50 | wait p95 | wait p99 | end-to-end p50 | p95 | p99 |
|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| 1 | 4 | 299 | 279–342 | 2.57 | 3741 ms | 5297 ms | 5460 ms | 3742 ms | 5299 ms | 5461 ms |
| 2 | 8 | 459 | 424–477 | 2.48 | 2120 ms | 3215 ms | 3283 ms | 2122 ms | 3217 ms | 3284 ms |
| 4 | 16 | 571 | 493–634 | 2.43 | 1522 ms | 2169 ms | 2210 ms | 1535 ms | 2171 ms | 2211 ms |
| 8 | 32 | 603 | 457–677 | 2.40 | 1337 ms | 1509 ms | 1552 ms | 1341 ms | 1515 ms | 1562 ms |

## 3. Scaling with real work (50 ms tasks, submitted as fast as possible)
$ loadtest  -payload sleep:50 -tasks 2000 -workers 1,2,4,8
payload sleep:50, 2000 tasks per run submitted as fast as possible, capacity 4 per worker, LISTEN/NOTIFY wake-ups, polling as backstop, durable commits; median of 3 runs by throughput, range across runs

| workers | slots | tasks/s | range | commits/task | wait p50 | wait p95 | wait p99 | end-to-end p50 | p95 | p99 |
|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| 1 | 4 | 51 | 49–51 | 3.19 | 19116 ms | 35516 ms | 36885 ms | 19170 ms | 35571 ms | 36937 ms |
| 2 | 8 | 93 | 90–94 | 2.75 | 9821 ms | 17633 ms | 18316 ms | 9876 ms | 17688 ms | 18376 ms |
| 4 | 16 | 162 | 158–164 | 2.62 | 4830 ms | 9036 ms | 9176 ms | 4891 ms | 9094 ms | 9232 ms |
| 8 | 32 | 282 | 277–286 | 2.51 | 2548 ms | 3648 ms | 3846 ms | 2604 ms | 3704 ms | 3916 ms |

$ loadtest  -payload sleep:50 -tasks 2000 -workers 1,2,4,8
payload sleep:50, 2000 tasks per run submitted as fast as possible, capacity 4 per worker, LISTEN/NOTIFY wake-ups, polling as backstop, synchronous_commit=off; median of 3 runs by throughput, range across runs

| workers | slots | tasks/s | range | commits/task | wait p50 | wait p95 | wait p99 | end-to-end p50 | p95 | p99 |
|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| 1 | 4 | 58 | 57–60 | 2.69 | 17313 ms | 32073 ms | 33243 ms | 17366 ms | 32128 ms | 33295 ms |
| 2 | 8 | 107 | 107–109 | 2.73 | 9456 ms | 17146 ms | 17777 ms | 9508 ms | 17199 ms | 17830 ms |
| 4 | 16 | 190 | 182–194 | 2.54 | 5118 ms | 9271 ms | 9570 ms | 5178 ms | 9326 ms | 9622 ms |
| 8 | 32 | 296 | 296–304 | 2.48 | 2655 ms | 4969 ms | 5076 ms | 2715 ms | 5022 ms | 5131 ms |

```

</details>

The before/after comparison and the wait-event samples of section 4 (each table row: workers, slots, tasks/s, range, commits/task, wait p50/p95/p99, end-to-end p50/p95/p99):

<details>
<summary>section 4</summary>

```
nonotify: 0 pg_notify calls left
## saturation, durable, polling only (-wake=false), 2000 tasks
-- before
| 4 | 16 | 183 | 162–185 | 2.43 | 3295 ms | 4309 ms | 4374 ms | 3299 ms | 4314 ms | 4382 ms |
| 8 | 32 | 209 | 194–215 | 2.35 | 203 ms | 485 ms | 648 ms | 208 ms | 490 ms | 651 ms |
-- nonotify
| 4 | 16 | 268 | 268–277 | 2.42 | 2458 ms | 4654 ms | 4810 ms | 2466 ms | 4658 ms | 4815 ms |
| 8 | 32 | 451 | 436–485 | 2.37 | 957 ms | 1311 ms | 1349 ms | 963 ms | 1319 ms | 1354 ms |
-- after
| 4 | 16 | 268 | 261–274 | 2.36 | 2787 ms | 4575 ms | 4743 ms | 2792 ms | 4590 ms | 4747 ms |
| 8 | 32 | 403 | 397–429 | 2.38 | 800 ms | 1686 ms | 1712 ms | 806 ms | 1691 ms | 1717 ms |
## saturation, durable, wake-ups, 2000 tasks
-- before
| 4 | 16 | 191 | 178–197 | 2.41 | 1852 ms | 2407 ms | 2427 ms | 1858 ms | 2413 ms | 2433 ms |
| 8 | 32 | 177 | 158–183 | 2.41 | 120 ms | 332 ms | 616 ms | 129 ms | 355 ms | 628 ms |
-- after
| 4 | 16 | 269 | 173–341 | 2.49 | 3225 ms | 3892 ms | 3910 ms | 3230 ms | 3898 ms | 3917 ms |
| 8 | 32 | 319 | 318–395 | 2.38 | 940 ms | 1882 ms | 1927 ms | 952 ms | 1893 ms | 1936 ms |
## steady 100 tasks/s, durable, wake-ups, 4 workers, 1500 tasks
-- before
| 4 | 16 | 96 | 161 ms–454 ms | 3.55 | 23 ms | 231 ms | 345 ms | 29 ms | 245 ms | 355 ms |
-- after
| 4 | 16 | 100 | 79 ms–255 ms | 3.68 | 20 ms | 79 ms | 183 ms | 28 ms | 103 ms | 194 ms |
## before: 8 workers, 4000 no-op tasks, durable, wake-ups
active backends per sample: 12.4
  Lock:object                   79.8%
  IO:WalSync                     6.9%
  CPU                            5.6%
  LWLock:BufferContent           4.7%
  Client:ClientRead              1.1%
  LWLock:WALWrite                1.1%
  Lock:transactionid             0.5%
  IO:WalWrite                    0.2%
vmstat (us sy id wa are CPU %):
 r  b   swpd   free   buff  cache   si   so    bi    bo   in   cs us sy id wa st gu
 0  1      0 14735356  27428 1049096    0    0     0  2432 7947 16010 13 22 50 16  0  0
 7  1      0 14734852  27428 1049248    0    0     0  2976 9614 19559 14 21 49 15  0  0
13  0      0 14734600  27436 1049456    0    0     0  3580 10395 21589 18 26 42 14  0  0
 5  1      0 14733848  27436 1049768    0    0     0  4480 11660 24818 22 26 40 12  0  0
 1  0      0 14733848  27436 1050072    0    0     0  4256 11749 24594 19 23 44 14  0  0
| 8 | 32 | 191 | 191–191 | 2.40 | 121 ms | 277 ms | 488 ms | 130 ms | 288 ms | 503 ms |

## after: 8 workers, 4000 no-op tasks, durable, wake-ups
active backends per sample: 7.5
  LWLock:WALWrite               65.1%
  CPU                           16.4%
  IO:WalSync                    12.9%
  Client:ClientRead              2.1%
  Lock:object                    1.6%
  LWLock:BufferContent           1.3%
  LWLock:WALInsert               0.3%
  IO:WalWrite                    0.3%
vmstat (us sy id wa are CPU %):
 r  b   swpd   free   buff  cache   si   so    bi    bo   in   cs us sy id wa st gu
10  0      0 14739304  27464 1050708    0    0     0  3072 8058 17694 26 26 36 12  0  0
 4  1      0 14739304  27472 1051148    0    0     0  4180 9295 20923 31 24 34 12  0  0
 0  1      0 14737548  27472 1051452    0    0     0  3048 8467 17973 25 16 44 15  0  0
 4  1      0 14736548  27472 1051900    0    0     0  3464 8434 18142 27 20 39 13  0  0
 9  0      0 14736300  27472 1052468    0    0     0  4840 9575 21985 37 26 28 10  0  0
| 8 | 32 | 372 | 372–372 | 2.40 | 2453 ms | 3128 ms | 3440 ms | 2459 ms | 3138 ms | 3468 ms |

```

</details>

The non-durable sample behind section 2:

<details>
<summary>saturated, synchronous_commit=off</summary>

```
## after: 8 workers, 4000 no-op tasks, synchronous_commit=off, wake-ups
active backends per sample: 3.7
  CPU                           58.8%
  LWLock:BufferContent          29.1%
  Client:ClientRead              8.1%
  LWLock:WALInsert               2.0%
  Lock:object                    2.0%
vmstat (us sy id wa are CPU %):
 r  b   swpd   free   buff  cache   si   so    bi    bo   in   cs us sy id wa st gu
14  0      0 14727432  27496 1050688    0    0     0  3000 7716 23617 58 26 16  0  0  0
28  0      0 14725568  27496 1051880    0    0     0  2480 7688 20597 50 20 30  0  0  0
14  0      0 14724076  27504 1052568    0    0     0  2560 7112 20047 49 23 27  0  0  0
21  0      0 14722920  27504 1053256    0    0     0  2328 7527 19921 47 25 28  0  0  0
| 8 | 32 | 601 | 601–601 | 2.36 | 2179 ms | 3232 ms | 3552 ms | 2186 ms | 3236 ms | 3571 ms |
```

</details>
