-- =============================================================================
-- Distributed Task Scheduler -- demonstration queries
--
-- Open this file in pgAdmin 4 (Query Tool) against the `scheduler` database
-- and run the blocks one at a time. Each block says what it proves, so it can
-- be walked through in order during a demonstration or written up as-is.
--
-- Run the coordinator with -store postgres and submit some work first:
-- the queries answer questions about data the scheduler has already produced.
-- =============================================================================


-- -----------------------------------------------------------------------------
-- 1. Is there anything in here at all?
--    Proves: the scheduler is writing its state to PostgreSQL, not to memory.
-- -----------------------------------------------------------------------------
SELECT (SELECT count(*) FROM tasks)       AS tasks,
       (SELECT count(*) FROM task_events) AS transitions_recorded,
       (SELECT count(*) FROM workers)     AS workers_registered;


-- -----------------------------------------------------------------------------
-- 2. Where is all the work right now?
--    Proves: the five task states are real and the system moves work through
--    them. Run it while a batch is in flight and it changes every second.
-- -----------------------------------------------------------------------------
SELECT * FROM v_task_summary;


-- -----------------------------------------------------------------------------
-- 3. The life of one task, start to finish.
--    Proves: the audit trail. Every transition is recorded in order, with the
--    worker that held it, the algorithm that chose that worker, and the gap
--    since the previous transition.
--
--    Replace the id with any task id from the dashboard.
-- -----------------------------------------------------------------------------
SELECT event_no, from_state, to_state, worker_id, algorithm, detail, since_previous
FROM   v_task_history
WHERE  task_id = 'task-000001';


-- -----------------------------------------------------------------------------
-- 4. How evenly did each algorithm spread the work?
--    Proves: THE central claim of the project -- that the three algorithms
--    behave differently. Round-robin should be flat (each worker gets the same
--    number). Least-loaded should NOT be flat: it follows how busy each worker
--    actually is, so a worker that draws short tasks receives more of them.
--
--    Submit an equal batch under each algorithm before running this.
-- -----------------------------------------------------------------------------
SELECT * FROM v_algorithm_fairness;


-- -----------------------------------------------------------------------------
-- 5. What did that cost in waiting time?
--    Proves: the trade-off behind the fairness result. avg_wait_seconds is how
--    long a task sat in PENDING before a worker started it; max_wait_seconds is
--    the worst case, which is where round-robin's habit of waiting for one
--    specific worker shows up.
-- -----------------------------------------------------------------------------
SELECT * FROM v_algorithm_stats;


-- -----------------------------------------------------------------------------
-- 6. What did each worker actually do?
--    Proves: the worker pool is real and the registry is live. last_heartbeat
--    advances every five seconds while the coordinator is running -- this is
--    the column Phase 3 will watch to declare a worker dead.
-- -----------------------------------------------------------------------------
SELECT * FROM v_worker_throughput;


-- -----------------------------------------------------------------------------
-- 7. Which tasks failed, and why?
--    Proves: failures are first-class, not just missing successes. Submit a
--    task whose payload starts with "fail" to create one.
-- -----------------------------------------------------------------------------
SELECT id, name, worker_id, algorithm, error, finished_at
FROM   tasks
WHERE  state = 'FAILED'
ORDER  BY finished_at DESC;


-- -----------------------------------------------------------------------------
-- 8. Did anything survive a crash?
--    Proves: durability and recovery. Kill the coordinator mid-batch (close the
--    window), start it again, and this query lists every task that was rescued.
--    A task that was RUNNING when the process died has no worker behind it any
--    more, so start-up returns it to PENDING and records why.
-- -----------------------------------------------------------------------------
SELECT task_id, from_state, to_state, at, detail
FROM   task_events
WHERE  detail = 'requeued after coordinator restart'
ORDER  BY at DESC;


-- -----------------------------------------------------------------------------
-- 9. Throughput over time.
--    Proves: the system's actual rate of work, per ten-second bucket. Useful as
--    a chart in the report -- export the result to CSV from pgAdmin.
-- -----------------------------------------------------------------------------
SELECT date_trunc('minute', finished_at)
         + make_interval(secs => floor(EXTRACT(SECOND FROM finished_at) / 10) * 10) AS bucket,
       count(*)                                  AS finished,
       count(*) FILTER (WHERE state = 'FAILED')  AS failed
FROM   tasks
WHERE  finished_at IS NOT NULL
GROUP  BY bucket
ORDER  BY bucket;


-- -----------------------------------------------------------------------------
-- 10. The slowest tasks.
--     Proves: per-task timing is retained, so outliers can be investigated
--     rather than guessed at.
-- -----------------------------------------------------------------------------
SELECT id, name, worker_id, algorithm,
       round(EXTRACT(EPOCH FROM (started_at  - created_at))::numeric, 3) AS waited_seconds,
       round(EXTRACT(EPOCH FROM (finished_at - started_at))::numeric, 3) AS ran_seconds
FROM   tasks
WHERE  finished_at IS NOT NULL
ORDER  BY (finished_at - started_at) DESC
LIMIT  10;


-- -----------------------------------------------------------------------------
-- 11. Does the ledger really outlive the task?
--     Proves: the deliberate absence of a foreign key on task_events. Delete a
--     task from the dashboard, then run this -- its history is still here, and
--     the last entry says it was deleted.
-- -----------------------------------------------------------------------------
SELECT e.task_id, e.from_state, e.to_state, e.detail, e.at
FROM   task_events e
LEFT   JOIN tasks t ON t.id = e.task_id
WHERE  t.id IS NULL          -- the task no longer exists
ORDER  BY e.at DESC;


-- -----------------------------------------------------------------------------
-- 12. Will the database refuse bad data?
--     Proves: the model is enforced by the schema, not merely by the
--     application. Each of these must fail. Run them one at a time.
-- -----------------------------------------------------------------------------
-- INSERT INTO tasks (id, seq, name, state) VALUES ('bad', 9001, 'x', 'SLEEPING');
--   -> violates tasks_state_check: SLEEPING is not a state in the lifecycle

-- INSERT INTO tasks (id, seq, name, state, worker_id) VALUES ('bad', 9002, 'x', 'PENDING', 'worker-1');
--   -> violates pending_has_no_worker: a queued task has no worker yet

-- INSERT INTO tasks (id, seq, name, state, worker_id) VALUES ('bad', 9003, 'x', 'RUNNING', 'ghost');
--   -> violates the foreign key: 'ghost' is not a registered worker

-- INSERT INTO workers (id, capacity) VALUES ('w', 0);
--   -> violates workers_capacity_check: a worker with no capacity cannot exist


-- -----------------------------------------------------------------------------
-- 13. Cross-check the dashboard's Lab against the database.
--     Proves: the experiments are measuring reality. Every experiment tags its
--     tasks (e2r1-*, e4r1-*, and so on), so the same numbers the Lab reports
--     can be recomputed here in SQL.
--
--     Experiment 2 (round-robin) should be flat; Experiment 3 (least-loaded)
--     should not be.
-- -----------------------------------------------------------------------------
SELECT split_part(name, '-', 1) AS experiment_run,
       algorithm,
       worker_id,
       count(*) AS tasks
FROM   tasks
WHERE  name ~ '^e[0-9]+r[0-9]+-'
GROUP  BY experiment_run, algorithm, worker_id
ORDER  BY experiment_run, worker_id;


-- -----------------------------------------------------------------------------
-- 14. Start again from empty.
--     Clears every table and resets task numbering, for a clean demonstration.
--     Stop the coordinator first.
-- -----------------------------------------------------------------------------
-- TRUNCATE tasks, task_events, workers RESTART IDENTITY CASCADE;
-- ALTER SEQUENCE task_id_seq RESTART WITH 1;
