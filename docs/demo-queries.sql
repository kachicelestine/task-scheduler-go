-- =============================================================================
-- task-scheduler-go: queries over a live cluster
--
-- Run against the scheduler's database (psql, pgAdmin, any client) while a
-- cluster is working, or after it has. Each block says what it shows. The
-- correctness checks at the end are the ones test/chaos runs after its
-- faults: each must return 0.
-- =============================================================================


-- -----------------------------------------------------------------------------
-- 1. Where is the work right now?
-- -----------------------------------------------------------------------------
SELECT * FROM v_task_summary;


-- -----------------------------------------------------------------------------
-- 2. Who leads, and since when?
--    expires_at moves forward on every renewal (every lease/3). A row whose
--    expires_at is in the past means the cluster is between leaders.
-- -----------------------------------------------------------------------------
SELECT holder, epoch, term_began_at, expires_at, expires_at > now() AS live, algorithm
FROM   leader;

-- The coordinators that have reported in recently, leader or not.
SELECT id, addr, started_at, last_seen
FROM   coordinators
WHERE  last_seen > now() - interval '10 seconds'
ORDER  BY id;


-- -----------------------------------------------------------------------------
-- 3. Leadership history: every term, and how long the cluster waited before
--    each one began. A resigned term is followed by a short wait; a crashed
--    leader is waited out to the end of its lease first.
-- -----------------------------------------------------------------------------
SELECT * FROM v_leader_terms;


-- -----------------------------------------------------------------------------
-- 4. The life of one task, with the fence of each dispatch and the leader
--    term that made each scheduling decision.
--    Replace the id with any task id.
-- -----------------------------------------------------------------------------
SELECT id AS event_no, coalesce(from_state, '(new)') AS from_state, to_state,
       worker_id, fence, epoch, detail, at,
       at - lag(at) OVER (ORDER BY id) AS since_previous
FROM   task_events
WHERE  task_id = 'task-000001'
ORDER  BY id;


-- -----------------------------------------------------------------------------
-- 5. Everything the leader took back: dispatches nobody claimed, and attempts
--    whose lease ran out (retried or dead-lettered), with the term that did it.
-- -----------------------------------------------------------------------------
SELECT * FROM v_recoveries ORDER BY at DESC LIMIT 50;


-- -----------------------------------------------------------------------------
-- 6. Tasks that needed more than one dispatch or attempt, and why.
--    fence counts dispatches; attempts counts executions begun.
-- -----------------------------------------------------------------------------
SELECT id, payload, state, fence AS dispatches, attempts, max_attempts, last_error
FROM   tasks
WHERE  fence > 1 OR attempts > 1
ORDER  BY fence DESC, attempts DESC
LIMIT  50;

-- Tasks waiting out a backoff before their next attempt.
SELECT id, attempts, max_attempts, retry_at - now() AS retry_in, last_error
FROM   tasks
WHERE  state = 'PENDING' AND retry_at > now()
ORDER  BY retry_at;


-- -----------------------------------------------------------------------------
-- 7. The dead-letter queue: tasks that used every attempt.
--    Replay one with POST /tasks/{id}/retry.
-- -----------------------------------------------------------------------------
SELECT * FROM v_dead_letters;


-- -----------------------------------------------------------------------------
-- 8. Workers: state (ALIVE, DEAD, LEFT), what each did, and when it was
--    last heard from.
-- -----------------------------------------------------------------------------
SELECT * FROM v_worker_throughput;

-- Work held right now, and how long each lease has left.
SELECT worker_id, id, state, fence, attempts, lease_expires_at - now() AS lease_left
FROM   tasks
WHERE  state IN ('DISPATCHED', 'RUNNING')
ORDER  BY lease_expires_at;


-- -----------------------------------------------------------------------------
-- 9. How the scheduling algorithms compare: how evenly each spread its work,
--    and what that cost in waiting time.
-- -----------------------------------------------------------------------------
SELECT * FROM v_algorithm_fairness;
SELECT * FROM v_algorithm_stats;


-- -----------------------------------------------------------------------------
-- 10. Throughput over time, in ten-second buckets.
-- -----------------------------------------------------------------------------
SELECT date_bin('10 seconds', finished_at, timestamptz '2000-01-01') AS bucket,
       count(*)                                   AS finished,
       count(*) FILTER (WHERE state = 'FAILED')   AS dead_lettered
FROM   tasks
WHERE  finished_at IS NOT NULL
GROUP  BY bucket
ORDER  BY bucket;


-- -----------------------------------------------------------------------------
-- 11. The ledger outlives the task: task_events has no foreign key to tasks.
--     Delete a task (DELETE /tasks/{id}) and its history is still here.
-- -----------------------------------------------------------------------------
SELECT e.task_id, e.from_state, e.to_state, e.detail, e.at
FROM   task_events e
LEFT   JOIN tasks t ON t.id = e.task_id
WHERE  t.id IS NULL
ORDER  BY e.id DESC
LIMIT  50;


-- =============================================================================
-- Correctness checks. Each counts violations and must return 0.
-- =============================================================================

-- Every history is one unbroken path: each event starts where the last ended.
SELECT count(*) AS broken_paths FROM (
    SELECT from_state, lag(to_state) OVER (PARTITION BY task_id ORDER BY id) AS prev
    FROM   task_events) e
WHERE  from_state IS DISTINCT FROM prev;

-- Each dispatch raises the fence by exactly one: 1, 2, 3...
SELECT count(*) AS fence_gaps FROM (
    SELECT fence, row_number() OVER (PARTITION BY task_id ORDER BY id) AS n
    FROM   task_events WHERE to_state = 'DISPATCHED') d
WHERE  fence <> n;

-- A completion was recorded by the worker its dispatch went to.
SELECT count(*) AS foreign_completions
FROM   task_events c
JOIN   task_events d ON d.task_id = c.task_id AND d.to_state = 'DISPATCHED' AND d.fence = c.fence
WHERE  c.to_state = 'COMPLETED' AND c.worker_id <> d.worker_id;

-- Leader terms are numbered without gaps and never overlap.
SELECT count(*) AS epoch_gaps FROM (
    SELECT epoch, row_number() OVER (ORDER BY epoch) AS n FROM leader_terms) x
WHERE  epoch <> n;

SELECT count(*) AS overlapping_terms FROM (
    SELECT began_at, lag(expires_at) OVER (ORDER BY epoch) AS prev_end FROM leader_terms) x
WHERE  began_at < prev_end;

-- Every scheduling write fell inside the term that made it.
SELECT count(*) AS writes_outside_their_term
FROM   task_events e
JOIN   leader_terms l ON l.epoch = e.epoch
WHERE  e.at < l.began_at OR e.at >= l.expires_at;


-- =============================================================================
-- The schema refuses bad rows whatever the application does. Each of these
-- must fail; run them one at a time.
-- =============================================================================
-- INSERT INTO tasks (id, seq, name, state) VALUES ('bad', 9001, 'x', 'SLEEPING');
--   -> tasks_state_check: SLEEPING is not a state

-- INSERT INTO tasks (id, seq, name, state, lease_expires_at)
--   VALUES ('bad', 9002, 'x', 'PENDING', now());
--   -> lease_only_while_held: only a dispatched or running task has a lease

-- INSERT INTO tasks (id, seq, name, state, lease_expires_at)
--   VALUES ('bad', 9003, 'x', 'RUNNING', now());
--   -> held_has_worker: a running task must name its worker

-- INSERT INTO tasks (id, seq, name, state, retry_at)
--   VALUES ('bad', 9004, 'x', 'COMPLETED', now());
--   -> retry_only_while_pending: only a waiting task has a backoff

-- INSERT INTO tasks (id, seq, name, state, attempts, max_attempts)
--   VALUES ('bad', 9005, 'x', 'PENDING', 4, 3);
--   -> attempts_within_limit
