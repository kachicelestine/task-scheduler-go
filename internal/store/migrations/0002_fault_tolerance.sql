-- 0002: fault tolerance.
--
-- Phase 1 ran every task inside the coordinator's own process, so a crash
-- lost the work in flight and a restart could only guess at what had been
-- running. Phase 2 moves workers into processes of their own, runs several
-- coordinators of which one leads, and makes every hand-off explicit in the
-- data, so that recovery is a query rather than a guess:
--
--   tasks.fence             raised on every dispatch; an outcome must quote it
--   tasks.lease_expires_at  the deadline on the current dispatch or attempt
--   tasks.attempts          executions begun, capped by max_attempts
--   tasks.retry_at          backoff: when a requeued task may run again
--   workers.state           ALIVE, DEAD (missed heartbeats) or LEFT (shut down)
--   leader                  the single leadership lease, and its epoch
--   leader_terms            every term there has been
--   coordinators            the coordinator processes, as they report themselves
--
-- Every deadline is computed with the database's now(). No process compares
-- its own clock with another's.

-- ---------------------------------------------------------------------------
-- Work that Phase 1 left in flight has no lease and no live worker; requeue
-- it before the constraints below would reject it.
-- ---------------------------------------------------------------------------
WITH orphans AS (
    SELECT id, state, worker_id, algorithm FROM tasks
    WHERE  state IN ('DISPATCHED','RUNNING')
), requeued AS (
    UPDATE tasks t SET state = 'PENDING', worker_id = NULL, updated_at = now(),
                       dispatched_at = NULL, started_at = NULL
    FROM   orphans o WHERE t.id = o.id
    RETURNING t.id, o.state AS from_state, o.worker_id, o.algorithm
)
INSERT INTO task_events (task_id, from_state, to_state, worker_id, algorithm, detail)
SELECT id, from_state, 'PENDING', worker_id, algorithm, 'requeued by migration 0002'
FROM   requeued;

-- ---------------------------------------------------------------------------
-- workers
-- ---------------------------------------------------------------------------
ALTER TABLE workers
    ADD COLUMN state TEXT NOT NULL DEFAULT 'ALIVE'
        CHECK (state IN ('ALIVE','DEAD','LEFT'));

COMMENT ON TABLE workers IS
    'Worker registry. Each worker process stamps last_heartbeat; the leader '
    'marks a worker DEAD when its heartbeat is older than the configured '
    'limit, and a worker that shuts down cleanly marks itself LEFT.';
COMMENT ON COLUMN workers.state IS
    'A DEAD worker that heartbeats again becomes ALIVE: death here is a '
    'suspicion, and every task it held is protected by its own lease, not by '
    'this column.';

-- ---------------------------------------------------------------------------
-- tasks
-- ---------------------------------------------------------------------------
ALTER TABLE tasks
    ADD COLUMN attempts         INTEGER     NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    ADD COLUMN max_attempts     INTEGER     NOT NULL DEFAULT 3 CHECK (max_attempts BETWEEN 1 AND 100),
    ADD COLUMN fence            BIGINT      NOT NULL DEFAULT 0 CHECK (fence >= 0),
    ADD COLUMN retry_at         TIMESTAMPTZ,
    ADD COLUMN lease_expires_at TIMESTAMPTZ,
    ADD COLUMN last_error       TEXT,

    ADD CONSTRAINT attempts_within_limit CHECK (attempts <= max_attempts),
    -- A task is held (DISPATCHED or RUNNING) exactly when it has a lease,
    -- and a held task always names the worker holding it.
    ADD CONSTRAINT lease_only_while_held CHECK (
        (state IN ('DISPATCHED','RUNNING')) = (lease_expires_at IS NOT NULL)
    ),
    ADD CONSTRAINT held_has_worker CHECK (
        state NOT IN ('DISPATCHED','RUNNING') OR worker_id IS NOT NULL
    ),
    ADD CONSTRAINT retry_only_while_pending CHECK (
        retry_at IS NULL OR state = 'PENDING'
    );

COMMENT ON COLUMN tasks.fence IS
    'Raised by one on every dispatch and never lowered. Claim, heartbeat, '
    'complete and fail all match on it, so a worker that lost its lease '
    'cannot overwrite the outcome of the worker that replaced it.';
COMMENT ON COLUMN tasks.attempts IS
    'Executions begun: raised when a worker claims the task, not when it is '
    'dispatched, so a dispatch that is never claimed costs nothing.';
COMMENT ON COLUMN tasks.lease_expires_at IS
    'While DISPATCHED: the claim deadline. While RUNNING: the run deadline, '
    'pushed forward by every heartbeat from the worker holding it.';
COMMENT ON COLUMN tasks.retry_at IS
    'A requeued task is not dispatchable before this time (backoff).';
COMMENT ON COLUMN tasks.last_error IS
    'The most recent failed attempt''s error, kept after a later attempt succeeds.';

-- Dispatchable() under the priority algorithm reads the most urgent first.
CREATE INDEX idx_tasks_pending_priority
    ON tasks (priority DESC, seq) WHERE state = 'PENDING';

-- Reap() looks for leases that have run out.
CREATE INDEX idx_tasks_lease
    ON tasks (lease_expires_at) WHERE state IN ('DISPATCHED','RUNNING');

-- ---------------------------------------------------------------------------
-- task_events
-- ---------------------------------------------------------------------------
ALTER TABLE task_events
    ADD COLUMN fence BIGINT,
    ADD COLUMN epoch BIGINT;

COMMENT ON COLUMN task_events.fence IS
    'The dispatch this transition belongs to.';
COMMENT ON COLUMN task_events.epoch IS
    'The leader term that made the transition, for dispatches and recovery.';

-- ---------------------------------------------------------------------------
-- Leadership
-- ---------------------------------------------------------------------------
-- One row. A coordinator becomes leader by updating it while it is expired
-- (or while it already holds it), which raises the epoch. Every scheduling
-- transaction re-reads this row FOR SHARE and checks the epoch it was given,
-- so a takeover waits for the old leader's transaction in flight, and the old
-- leader's next one is refused. That is the whole fencing argument.
CREATE TABLE leader (
    id            BOOLEAN     PRIMARY KEY DEFAULT true CHECK (id),
    holder        TEXT,
    epoch         BIGINT      NOT NULL DEFAULT 0,
    term_began_at TIMESTAMPTZ,
    expires_at    TIMESTAMPTZ NOT NULL DEFAULT '-infinity',
    algorithm     TEXT        NOT NULL DEFAULT 'roundrobin'
                              CHECK (algorithm IN ('roundrobin','priority','leastloaded'))
);
INSERT INTO leader DEFAULT VALUES;

COMMENT ON TABLE leader IS
    'The leadership lease. Exactly one row. algorithm is the cluster-wide '
    'scheduling algorithm, kept here so that a new leader inherits it.';

CREATE TABLE leader_terms (
    epoch      BIGINT      PRIMARY KEY,
    holder     TEXT        NOT NULL,
    began_at   TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    resigned   BOOLEAN     NOT NULL DEFAULT false
);

COMMENT ON TABLE leader_terms IS
    'One row per term. expires_at follows every renewal, so once a later term '
    'exists it records when this one ended. The primary key is the proof '
    'that no epoch ever had two holders.';

CREATE TABLE coordinators (
    id         TEXT        PRIMARY KEY,
    addr       TEXT        NOT NULL DEFAULT '',
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen  TIMESTAMPTZ NOT NULL DEFAULT now()
);

COMMENT ON TABLE coordinators IS
    'Every coordinator process, leader or follower, as it last reported itself.';

-- ---------------------------------------------------------------------------
-- Backoff
-- ---------------------------------------------------------------------------
-- Full jitter: a uniformly random delay between zero and
-- min(cap, base * 2^(attempts - 1)). Spreading retries over the whole window
-- keeps a burst of failures from coming back as a burst of retries.
-- (The exponent is capped so that a large attempt count cannot overflow.)
CREATE FUNCTION retry_delay(attempts INTEGER, base INTERVAL, cap INTERVAL)
RETURNS INTERVAL
LANGUAGE sql VOLATILE
AS $$
    SELECT random() * least(cap, base * power(2, least(greatest(attempts, 1) - 1, 30)))
$$;

-- ---------------------------------------------------------------------------
-- Reporting views
-- ---------------------------------------------------------------------------
DROP VIEW v_worker_throughput;
CREATE VIEW v_worker_throughput AS
SELECT w.id                                                   AS worker_id,
       w.state,
       w.capacity,
       count(t.id) FILTER (WHERE t.state = 'COMPLETED')        AS completed,
       count(t.id) FILTER (WHERE t.state = 'FAILED')           AS failed,
       count(t.id) FILTER (WHERE t.state IN ('DISPATCHED','RUNNING')) AS in_flight,
       round(avg(EXTRACT(EPOCH FROM (t.finished_at - t.started_at)))::numeric, 3)
                                                              AS avg_run_seconds,
       w.last_heartbeat
FROM   workers w
LEFT   JOIN tasks t ON t.worker_id = w.id
GROUP  BY w.id, w.state, w.capacity, w.last_heartbeat
ORDER  BY w.id;

-- The dead-letter queue: tasks that used every attempt.
CREATE VIEW v_dead_letters AS
SELECT id, name, payload, attempts, max_attempts, error, worker_id AS last_worker,
       finished_at
FROM   tasks
WHERE  state = 'FAILED'
ORDER  BY finished_at DESC;

-- Every recovery action the leader took (an unclaimed dispatch or an expired
-- lease taken back), and which term took it. Failures a worker reported
-- itself are not recoveries and carry no epoch.
CREATE VIEW v_recoveries AS
SELECT e.at, e.task_id, e.from_state, e.to_state, e.worker_id, e.fence, e.epoch, e.detail
FROM   task_events e
WHERE  e.epoch IS NOT NULL
  AND  e.to_state IN ('PENDING','FAILED')
ORDER  BY e.id;

-- Leadership history, with how long the cluster went without a leader
-- before each term began.
CREATE VIEW v_leader_terms AS
SELECT epoch, holder, began_at, expires_at AS ended_or_expires_at, resigned,
       began_at - lag(expires_at) OVER (ORDER BY epoch) AS leaderless_before
FROM   leader_terms
ORDER  BY epoch;
