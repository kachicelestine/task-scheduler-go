-- Distributed Task Scheduler -- PostgreSQL schema
--
-- The coordinator applies this file itself on start-up, so you never have to
-- run it by hand. It is shipped as a readable file as well so the schema can
-- be inspected, reviewed, or recreated from pgAdmin 4 (Query Tool -> paste ->
-- Execute). Every statement is idempotent: running it twice is harmless.
--
-- This is a create-if-absent bootstrap rather than a migration framework:
-- existing tables are left alone. If this file changes, drop the three tables
-- and let the coordinator rebuild them.
--
-- Three tables, each with one job:
--
--   workers      who is available to run work, and when we last heard from them
--   tasks        the current state of every task -- the state store proper
--   task_events  an append-only ledger of every state transition that occurred
--
-- The split between `tasks` and `task_events` is the important one. `tasks`
-- answers "what is true now" and is updated in place; `task_events` answers
-- "what happened, in what order" and is only ever inserted into. Scheduling
-- reads and writes `tasks`; the report's measurements come from `task_events`
-- and the timestamp columns on `tasks`.

-- ---------------------------------------------------------------------------
-- workers
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS workers (
    id             TEXT        PRIMARY KEY,
    capacity       INTEGER     NOT NULL CHECK (capacity > 0),
    registered_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_heartbeat TIMESTAMPTZ NOT NULL DEFAULT now()
);

COMMENT ON TABLE  workers IS
    'Worker registry. last_heartbeat is stamped by the running coordinator; '
    'Phase 3 turns a stale heartbeat into failure detection and re-queuing.';
COMMENT ON COLUMN workers.capacity IS
    'How many tasks this worker may hold at once (one running plus one queued).';

-- ---------------------------------------------------------------------------
-- tasks -- the state store
-- ---------------------------------------------------------------------------

-- Submission order has to survive restarts and has to be a number, not a
-- string, so that ordering stays correct past the millionth task.
CREATE SEQUENCE IF NOT EXISTS task_id_seq;

CREATE TABLE IF NOT EXISTS tasks (
    id            TEXT        PRIMARY KEY,
    seq           BIGINT      NOT NULL UNIQUE,
    name          TEXT        NOT NULL CHECK (length(trim(name)) > 0),
    payload       TEXT        NOT NULL DEFAULT '',
    priority      INTEGER     NOT NULL DEFAULT 0,
    state         TEXT        NOT NULL
                              CHECK (state IN ('PENDING','DISPATCHED','RUNNING','COMPLETED','FAILED')),
    worker_id     TEXT        REFERENCES workers (id) ON DELETE SET NULL,
    algorithm     TEXT        CHECK (algorithm IN ('roundrobin','priority','leastloaded')),
    result        TEXT,
    error         TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    dispatched_at TIMESTAMPTZ,
    started_at    TIMESTAMPTZ,
    finished_at   TIMESTAMPTZ,

    -- A task that has finished must say how, and must not claim both.
    CONSTRAINT outcome_matches_state CHECK (
        (state = 'COMPLETED' AND error  IS NULL) OR
        (state = 'FAILED'    AND result IS NULL) OR
        (state IN ('PENDING','DISPATCHED','RUNNING'))
    ),
    -- A task waiting in the queue must not be attributed to a worker.
    -- The reverse is deliberately not required: a finished task keeps its
    -- record after the worker that ran it is retired (see ON DELETE SET NULL).
    CONSTRAINT pending_has_no_worker CHECK (
        state <> 'PENDING' OR worker_id IS NULL
    )
);

COMMENT ON TABLE  tasks IS
    'Current state of every task. Updated in place; the history lives in task_events.';
COMMENT ON COLUMN tasks.seq IS
    'Submission order. The printable id is derived from it, but ordering uses '
    'this so it stays numeric.';
COMMENT ON COLUMN tasks.algorithm IS
    'Which scheduling algorithm was in force when this task was dispatched. '
    'This is what makes the algorithms comparable after the fact.';
COMMENT ON COLUMN tasks.worker_id IS
    'ON DELETE SET NULL: retiring a worker must never delete the record of '
    'the work it did.';

-- Pending() reads PENDING tasks in submission order on every dispatch tick.
CREATE INDEX IF NOT EXISTS idx_tasks_pending
    ON tasks (state, seq) WHERE state = 'PENDING';

-- LoadByWorker() counts each worker's non-terminal tasks on every tick.
CREATE INDEX IF NOT EXISTS idx_tasks_live_by_worker
    ON tasks (worker_id) WHERE state IN ('DISPATCHED','RUNNING');

-- The reporting views group by algorithm over finished tasks.
CREATE INDEX IF NOT EXISTS idx_tasks_algorithm
    ON tasks (algorithm) WHERE finished_at IS NOT NULL;

-- ---------------------------------------------------------------------------
-- task_events -- the append-only ledger
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS task_events (
    id         BIGSERIAL   PRIMARY KEY,
    task_id    TEXT        NOT NULL,
    from_state TEXT,
    to_state   TEXT        NOT NULL
                           CHECK (to_state IN ('PENDING','DISPATCHED','RUNNING','COMPLETED','FAILED','DELETED')),
    worker_id  TEXT,
    algorithm  TEXT,
    detail     TEXT,
    at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

COMMENT ON TABLE task_events IS
    'Append-only audit trail: one row per state transition, never updated or '
    'deleted. Deliberately carries NO foreign key to tasks -- a ledger has to '
    'outlive the row it describes, and DELETE /tasks/{id} must not be able to '
    'erase the record that the task ever existed. task_id is indexed instead.';
COMMENT ON COLUMN task_events.to_state IS
    'Allows DELETED, which is a transition a task can make but not a state a '
    'row in `tasks` can hold.';

CREATE INDEX IF NOT EXISTS idx_task_events_task ON task_events (task_id, id);
CREATE INDEX IF NOT EXISTS idx_task_events_at   ON task_events (at);

-- ---------------------------------------------------------------------------
-- Reporting views -- what the database is for at defence time
-- ---------------------------------------------------------------------------

-- How much work is in each state right now.
DROP VIEW IF EXISTS v_task_summary;
CREATE VIEW v_task_summary AS
SELECT state,
       count(*)                                        AS tasks,
       round(100.0 * count(*) / NULLIF(sum(count(*)) OVER (), 0), 1) AS percent
FROM   tasks
GROUP  BY state
ORDER  BY tasks DESC;

-- What each worker actually did: throughput, failure rate, average run time.
DROP VIEW IF EXISTS v_worker_throughput;
CREATE VIEW v_worker_throughput AS
SELECT w.id                                                   AS worker_id,
       w.capacity,
       count(t.id) FILTER (WHERE t.state = 'COMPLETED')        AS completed,
       count(t.id) FILTER (WHERE t.state = 'FAILED')           AS failed,
       count(t.id) FILTER (WHERE t.state IN ('DISPATCHED','RUNNING')) AS in_flight,
       round(avg(EXTRACT(EPOCH FROM (t.finished_at - t.started_at)))::numeric, 3)
                                                              AS avg_run_seconds,
       w.last_heartbeat
FROM   workers w
LEFT   JOIN tasks t ON t.worker_id = w.id
GROUP  BY w.id, w.capacity, w.last_heartbeat
ORDER  BY w.id;

-- The comparison the project exists to make: how the three algorithms differ
-- on waiting time, run time and failure rate over the same kind of work.
DROP VIEW IF EXISTS v_algorithm_stats;
CREATE VIEW v_algorithm_stats AS
SELECT algorithm,
       count(*)                                                   AS tasks,
       round(avg(EXTRACT(EPOCH FROM (started_at  - created_at)))::numeric, 3) AS avg_wait_seconds,
       round(max(EXTRACT(EPOCH FROM (started_at  - created_at)))::numeric, 3) AS max_wait_seconds,
       round(avg(EXTRACT(EPOCH FROM (finished_at - started_at)))::numeric, 3) AS avg_run_seconds,
       count(*) FILTER (WHERE state = 'FAILED')                   AS failed
FROM   tasks
WHERE  algorithm IS NOT NULL AND started_at IS NOT NULL AND finished_at IS NOT NULL
GROUP  BY algorithm
ORDER  BY avg_wait_seconds;

-- The fairness evidence: how evenly each algorithm spread work across the pool.
-- Round-robin should be flat; least-loaded should not be, and that is the point.
DROP VIEW IF EXISTS v_algorithm_fairness;
CREATE VIEW v_algorithm_fairness AS
SELECT algorithm,
       worker_id,
       count(*)                                            AS tasks,
       round(100.0 * count(*) /
             NULLIF(sum(count(*)) OVER (PARTITION BY algorithm), 0), 1) AS percent_of_batch
FROM   tasks
WHERE  algorithm IS NOT NULL AND worker_id IS NOT NULL
GROUP  BY algorithm, worker_id
ORDER  BY algorithm, worker_id;

-- One task's life, in order. Swap the id in the WHERE clause when demonstrating.
DROP VIEW IF EXISTS v_task_history;
CREATE VIEW v_task_history AS
SELECT e.task_id,
       e.id                                   AS event_no,
       coalesce(e.from_state, '(new)')        AS from_state,
       e.to_state,
       e.worker_id,
       e.algorithm,
       e.detail,
       e.at,
       e.at - lag(e.at) OVER (PARTITION BY e.task_id ORDER BY e.id) AS since_previous
FROM   task_events e
ORDER  BY e.task_id, e.id;
