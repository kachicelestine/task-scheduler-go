package store

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kachicelestine/task-scheduler-go/internal/task"
)

// DefaultDSN is where processes look for PostgreSQL unless told otherwise
// by -dsn or the DATABASE_URL environment variable.
const DefaultDSN = "postgres://postgres:postgres@localhost:5432/scheduler?sslmode=disable"

// opTimeout caps any single database call. A loop that blocks forever on a
// database is worse than one that logs an error and tries again.
const opTimeout = 5 * time.Second

// taskColumns is the projection every task query shares. NULL text becomes
// the empty string here rather than in Go; the two nullable times are
// scanned into pointers.
const taskColumns = `id, name, payload, priority, state,
	coalesce(worker_id, ''), coalesce(algorithm, ''),
	coalesce(result, ''), coalesce(error, ''),
	attempts, max_attempts, coalesce(last_error, ''), fence,
	retry_at, lease_expires_at, created_at, updated_at`

// Durations go to SQL as whole microseconds and come back as intervals:
// `$n::bigint * interval '1 microsecond'`.
func micros(d time.Duration) int64 { return d.Microseconds() }

// Postgres keeps everything in PostgreSQL. It is safe to share between
// goroutines, and between processes: every coordinator and worker opens its
// own, and they coordinate through nothing else.
type Postgres struct {
	pool *pgxpool.Pool
	name string

	// Wake-ups travel on two NOTIFY channels named after the schema, so that
	// separate schemas in one database (the tests use one each) do not wake
	// each other.
	chDispatch, chChange string
	wake                 hub             // delivers what the listener hears
	outbox               outbox          // collects what the notifier sends
	ctx                  context.Context // ends at Close; the background loops run until then
	stop                 context.CancelFunc
	background           sync.WaitGroup
}

// outbox collects the wake-ups that writes have committed and the notifier
// has not yet sent. Repeats collapse: one "change" and one wake per worker
// say all there is to say.
type outbox struct {
	mu      sync.Mutex
	change  bool
	workers map[string]bool
	ready   chan struct{} // capacity 1: the notifier has something to send
}

func (o *outbox) put(change bool, workers []string) {
	o.mu.Lock()
	o.change = o.change || change
	for _, w := range workers {
		o.workers[w] = true
	}
	o.mu.Unlock()
	select {
	case o.ready <- struct{}{}:
	default:
	}
}

func (o *outbox) take() (change bool, workers []string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	change, o.change = o.change, false
	for w := range o.workers {
		workers = append(workers, w)
	}
	clear(o.workers)
	return change, workers
}

// OpenPostgres connects to dsn, brings the schema up to date, and returns a
// ready store.
func OpenPostgres(ctx context.Context, dsn string) (*Postgres, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse dsn: %w", err)
	}
	// A process that stops in the middle of a transaction (paused, cut off,
	// wedged) cannot end it, and its locks would outlive it: a leader paused
	// inside a scheduling transaction holds the leader row and blocks every
	// takeover, and a worker paused inside a heartbeat hides its tasks from
	// the reaper, which skips locked rows. Every transaction here is a few
	// statements sent back to back, so the server may end any that sits idle
	// for as long as the client would have waited for it anyway.
	if _, set := cfg.ConnConfig.RuntimeParams["idle_in_transaction_session_timeout"]; !set {
		cfg.ConnConfig.RuntimeParams["idle_in_transaction_session_timeout"] =
			fmt.Sprintf("%dms", opTimeout.Milliseconds())
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}
	where := fmt.Sprintf("%s@%s:%d", cfg.ConnConfig.Database, cfg.ConnConfig.Host, cfg.ConnConfig.Port)
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("connect to %s: %w", where, err)
	}
	if _, err := Migrate(ctx, dsn); err != nil {
		pool.Close()
		return nil, err
	}
	var schema string
	if err := pool.QueryRow(ctx, `SELECT current_schema()`).Scan(&schema); err != nil {
		pool.Close()
		return nil, err
	}
	p := &Postgres{pool: pool, name: "postgres (" + where + ")",
		chDispatch: schema + ".dispatch", chChange: schema + ".change",
		outbox: outbox{workers: make(map[string]bool), ready: make(chan struct{}, 1)}}
	p.ctx, p.stop = context.WithCancel(context.Background())
	p.wake.onFirst = func() {
		p.background.Add(1)
		go p.listen()
	}
	p.background.Add(1)
	go p.notify()
	return p, nil
}

func (p *Postgres) Backend() string { return p.name }

func (p *Postgres) Close() error {
	p.stop()
	p.background.Wait()
	p.pool.Close()
	return nil
}

// notify sends the wake-ups that writes have committed, outside the
// transactions that made them.
//
// PostgreSQL orders notifications by serialising the commits of the
// transactions that send them: each takes a database-wide lock before
// writing its commit record and keeps it until the record is flushed. Sent
// from inside the writes, notifications made every write wait its turn at
// that lock for a disk flush of its own, and no two could share one; that,
// not the disk, set the throughput ceiling. Sent from here, they go in one
// statement for everything that has collected, with synchronous_commit off
// for that statement alone (a notification needs no durability), so the
// lock is held for no flush at all.
//
// A wake-up lost here (an error, or a crash after the write committed) only
// costs its recipient a poll interval.
func (p *Postgres) notify() {
	defer p.background.Done()
	for {
		select {
		case <-p.ctx.Done():
			return
		case <-p.outbox.ready:
		}
		change, workers := p.outbox.take()
		channels := make([]string, 0, len(workers)+1)
		payloads := make([]string, 0, len(workers)+1)
		if change {
			channels, payloads = append(channels, p.chChange), append(payloads, "")
		}
		for _, w := range workers {
			channels, payloads = append(channels, p.chDispatch), append(payloads, w)
		}
		ctx, cancel := timeout(p.ctx)
		_, _ = p.pool.Exec(ctx, `SELECT set_config('synchronous_commit', 'off', true), pg_notify(c, m)
			FROM unnest($1::text[], $2::text[]) AS n(c, m)`, channels, payloads)
		cancel()
	}
}

// WakeOnDispatch implements Waker.
func (p *Postgres) WakeOnDispatch(ctx context.Context, workerID string) <-chan struct{} {
	return p.wake.subscribe(ctx, workerID)
}

// WakeOnChange implements Waker.
func (p *Postgres) WakeOnChange(ctx context.Context) <-chan struct{} {
	return p.wake.subscribe(ctx, "")
}

// listen holds one connection out of the pool in LISTEN mode and fans its
// notifications out to subscribers, reconnecting until the store is closed.
func (p *Postgres) listen() {
	defer p.background.Done()
	for p.ctx.Err() == nil {
		_ = p.listenOnce()
		select {
		case <-p.ctx.Done():
		case <-time.After(time.Second):
		}
	}
}

func (p *Postgres) listenOnce() error {
	pc, err := p.pool.Acquire(p.ctx)
	if err != nil {
		return err
	}
	conn := pc.Hijack() // a listening connection must not go back to the pool
	defer conn.Close(context.Background())
	for _, ch := range []string{p.chDispatch, p.chChange} {
		if _, err := conn.Exec(p.ctx, "LISTEN "+pgx.Identifier{ch}.Sanitize()); err != nil {
			return err
		}
	}
	// Anything sent before LISTEN took effect was missed: wake everyone once.
	p.wake.wakeAll()
	for {
		n, err := conn.WaitForNotification(p.ctx)
		if err != nil {
			return err
		}
		if n.Channel == p.chDispatch {
			p.wake.wakeWorker(n.Payload)
		} else {
			p.wake.wakeChange()
		}
	}
}

func scanTask(row pgx.Row) (task.Task, error) {
	var t task.Task
	var retryAt, leaseAt *time.Time
	err := row.Scan(&t.ID, &t.Name, &t.Payload, &t.Priority, &t.State,
		&t.WorkerID, &t.Algorithm, &t.Result, &t.Error,
		&t.Attempts, &t.MaxAttempts, &t.LastError, &t.Fence,
		&retryAt, &leaseAt, &t.CreatedAt, &t.UpdatedAt)
	if retryAt != nil {
		t.RetryAt = *retryAt
	}
	if leaseAt != nil {
		t.LeaseExpiresAt = *leaseAt
	}
	return t, err
}

func timeout(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, opTimeout)
}

func (p *Postgres) tx(ctx context.Context, fn func(context.Context, pgx.Tx) error) error {
	ctx, cancel := timeout(ctx)
	defer cancel()
	return pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error { return fn(ctx, tx) })
}

func (p *Postgres) tasks(ctx context.Context, q string, args ...any) ([]task.Task, error) {
	ctx, cancel := timeout(ctx)
	defer cancel()
	rows, err := p.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (task.Task, error) { return scanTask(r) })
}

// checkTerm is the fence on leadership. It runs first in every scheduling
// transaction and holds a share lock on the leader row until that
// transaction ends. A takeover must update the row, so it waits for this
// transaction to finish; once it has, this term's epoch no longer matches
// and the deposed leader's next transaction stops here.
func checkTerm(ctx context.Context, tx pgx.Tx, term Term) error {
	var ok bool
	err := tx.QueryRow(ctx, `SELECT true FROM leader
		WHERE holder = $1 AND epoch = $2 AND expires_at > now() FOR SHARE`,
		term.Holder, term.Epoch).Scan(&ok)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotLeader
	}
	return err
}

// --- clients ---

func (p *Postgres) Create(ctx context.Context, nt NewTask) (task.Task, error) {
	nt, err := nt.normalized()
	if err != nil {
		return task.Task{}, err
	}
	ctx, cancel := timeout(ctx)
	defer cancel()

	// The printable id and the ordering key come from one nextval, so they
	// can never disagree; the task and its first event are one statement.
	const q = `WITH n AS (SELECT nextval('task_id_seq') AS seq),
		t AS (
			INSERT INTO tasks (id, seq, name, payload, priority, state, max_attempts)
			SELECT 'task-' || lpad(n.seq::text, 6, '0'), n.seq, $1::text, $2::text, $3::int, 'PENDING', $4::int FROM n
			RETURNING *
		), e AS (
			INSERT INTO task_events (task_id, to_state, detail)
			SELECT id, 'PENDING', 'submitted' FROM t
		)
		SELECT ` + taskColumns + ` FROM t`
	t, err := scanTask(p.pool.QueryRow(ctx, q, nt.Name, nt.Payload, nt.Priority, nt.MaxAttempts))
	if err != nil {
		return task.Task{}, fmt.Errorf("insert task: %w", err)
	}
	p.outbox.put(true, nil)
	return t, nil
}

func (p *Postgres) Get(ctx context.Context, id string) (task.Task, error) {
	ctx, cancel := timeout(ctx)
	defer cancel()
	t, err := scanTask(p.pool.QueryRow(ctx, `SELECT `+taskColumns+` FROM tasks WHERE id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return task.Task{}, ErrNotFound
	}
	return t, err
}

func (p *Postgres) List(ctx context.Context, opt ListOptions) ([]task.Task, error) {
	limit := opt.Limit
	if limit <= 0 {
		limit = 500
	}
	return p.tasks(ctx, `SELECT `+taskColumns+` FROM tasks
		WHERE $1 = '' OR state = $1 ORDER BY seq DESC LIMIT $2`, string(opt.State), limit)
}

func (p *Postgres) Counts(ctx context.Context) (map[task.State]int, error) {
	ctx, cancel := timeout(ctx)
	defer cancel()
	rows, err := p.pool.Query(ctx, `SELECT state, count(*) FROM tasks GROUP BY state`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[task.State]int)
	for rows.Next() {
		var s task.State
		var n int
		if err := rows.Scan(&s, &n); err != nil {
			return nil, err
		}
		out[s] = n
	}
	return out, rows.Err()
}

func (p *Postgres) Delete(ctx context.Context, id string) error {
	ctx, cancel := timeout(ctx)
	defer cancel()

	// The ledger keeps the record though the task is gone, which is why
	// task_events carries no foreign key to tasks.
	const q = `WITH d AS (
			DELETE FROM tasks WHERE id = $1
			RETURNING id, state, worker_id, algorithm, fence
		)
		INSERT INTO task_events (task_id, from_state, to_state, worker_id, algorithm, fence, detail)
		SELECT id, state, 'DELETED', worker_id, algorithm, fence, 'deleted by client' FROM d`
	tag, err := p.pool.Exec(ctx, q, id)
	if err != nil {
		return fmt.Errorf("delete task: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *Postgres) Events(ctx context.Context, taskID string) ([]task.Event, error) {
	ctx, cancel := timeout(ctx)
	defer cancel()

	rows, err := p.pool.Query(ctx, `SELECT id, task_id, coalesce(from_state, ''), to_state,
			coalesce(worker_id, ''), coalesce(algorithm, ''), coalesce(fence, 0),
			coalesce(epoch, 0), coalesce(detail, ''), at
		FROM task_events WHERE task_id = $1 ORDER BY id`, taskID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (task.Event, error) {
		var e task.Event
		err := r.Scan(&e.Seq, &e.TaskID, &e.From, &e.To, &e.WorkerID, &e.Algorithm,
			&e.Fence, &e.Epoch, &e.Detail, &e.At)
		return e, err
	})
}

func (p *Postgres) Retry(ctx context.Context, id string) (task.Task, error) {
	ctx, cancel := timeout(ctx)
	defer cancel()

	const q = `WITH r AS (
			UPDATE tasks SET state = 'PENDING', attempts = 0, error = NULL, worker_id = NULL,
				retry_at = NULL, dispatched_at = NULL, started_at = NULL, finished_at = NULL,
				updated_at = now()
			WHERE id = $1 AND state = 'FAILED'
			RETURNING *
		), e AS (
			INSERT INTO task_events (task_id, from_state, to_state, fence, detail)
			SELECT id, 'FAILED', 'PENDING', fence, 'retried by client' FROM r
		)
		SELECT ` + taskColumns + ` FROM r`
	t, err := scanTask(p.pool.QueryRow(ctx, q, id))
	if errors.Is(err, pgx.ErrNoRows) {
		if _, err := p.Get(ctx, id); err != nil {
			return task.Task{}, err
		}
		return task.Task{}, ErrNotRetryable
	}
	if err == nil {
		p.outbox.put(true, nil)
	}
	return t, err
}

// --- coordinators ---

func (p *Postgres) Lead(ctx context.Context, id string, ttl time.Duration) (Term, error) {
	ctx, cancel := timeout(ctx)
	defer cancel()

	// One statement: take the lease if it has run out, or renew it if it is
	// ours. The epoch rises whenever the lease had lapsed, even back to the
	// same holder, because anything that holder did under the old epoch may
	// already have been refused. Two coordinators racing for an expired
	// lease both match the WHERE; the second waits on the row lock, re-reads
	// the row, finds it live and held by the first, and updates nothing.
	const q = `WITH won AS (
			UPDATE leader l SET
				epoch = CASE WHEN l.holder = $1 AND l.expires_at > now()
				             THEN l.epoch ELSE l.epoch + 1 END,
				term_began_at = CASE WHEN l.holder = $1 AND l.expires_at > now()
				                     THEN l.term_began_at ELSE now() END,
				holder = $1,
				expires_at = now() + $2::bigint * interval '1 microsecond'
			WHERE l.id AND (l.holder = $1 OR l.expires_at <= now())
			RETURNING l.holder, l.epoch, l.algorithm, l.term_began_at, l.expires_at
		), term AS (
			INSERT INTO leader_terms (epoch, holder, began_at, expires_at)
			SELECT epoch, holder, term_began_at, expires_at FROM won
			ON CONFLICT (epoch) DO UPDATE SET expires_at = EXCLUDED.expires_at
		)
		SELECT holder, epoch, algorithm, expires_at FROM won`

	var t Term
	err := p.pool.QueryRow(ctx, q, id, micros(ttl)).Scan(&t.Holder, &t.Epoch, &t.Algorithm, &t.ExpiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		current, err := p.currentTerm(ctx)
		if err != nil {
			return Term{}, err
		}
		return current, ErrNotLeader
	}
	return t, err
}

// currentTerm reads the leader row; Holder is empty when the lease has run out.
func (p *Postgres) currentTerm(ctx context.Context) (Term, error) {
	var t Term
	var expires *time.Time
	err := p.pool.QueryRow(ctx, `SELECT
			coalesce(CASE WHEN expires_at > now() THEN holder END, ''), epoch, algorithm,
			CASE WHEN expires_at > now() THEN expires_at END
		FROM leader`).Scan(&t.Holder, &t.Epoch, &t.Algorithm, &expires)
	if expires != nil {
		t.ExpiresAt = *expires
	}
	return t, err
}

func (p *Postgres) Resign(ctx context.Context, id string) error {
	ctx, cancel := timeout(ctx)
	defer cancel()

	const q = `WITH r AS (
			UPDATE leader SET expires_at = now()
			WHERE holder = $1 AND expires_at > now()
			RETURNING epoch
		)
		UPDATE leader_terms t SET expires_at = now(), resigned = true
		FROM r WHERE t.epoch = r.epoch`
	_, err := p.pool.Exec(ctx, q, id)
	return err
}

func (p *Postgres) Announce(ctx context.Context, id, addr string) error {
	ctx, cancel := timeout(ctx)
	defer cancel()
	_, err := p.pool.Exec(ctx, `INSERT INTO coordinators (id, addr) VALUES ($1, $2)
		ON CONFLICT (id) DO UPDATE SET addr = EXCLUDED.addr, last_seen = now()`, id, addr)
	return err
}

func (p *Postgres) Cluster(ctx context.Context, seenWithin time.Duration) (Cluster, error) {
	ctx, cancel := timeout(ctx)
	defer cancel()

	var c Cluster
	var err error
	if c.Leader, err = p.currentTerm(ctx); err != nil {
		return Cluster{}, err
	}
	rows, err := p.pool.Query(ctx, `SELECT id, addr, started_at, last_seen FROM coordinators
		WHERE last_seen > now() - $1::bigint * interval '1 microsecond' ORDER BY id`, micros(seenWithin))
	if err != nil {
		return Cluster{}, err
	}
	c.Coordinators, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (Coordinator, error) {
		var co Coordinator
		err := r.Scan(&co.ID, &co.Addr, &co.StartedAt, &co.LastSeen)
		return co, err
	})
	return c, err
}

func (p *Postgres) SetAlgorithm(ctx context.Context, name string) error {
	ctx, cancel := timeout(ctx)
	defer cancel()
	_, err := p.pool.Exec(ctx, `UPDATE leader SET algorithm = $1`, name)
	return err
}

// --- the leader ---

func (p *Postgres) Dispatchable(ctx context.Context, limit int, byPriority bool) ([]task.Task, error) {
	order := "seq"
	if byPriority {
		order = "priority DESC, seq"
	}
	return p.tasks(ctx, `SELECT `+taskColumns+` FROM tasks
		WHERE state = 'PENDING' AND (retry_at IS NULL OR retry_at <= now())
		ORDER BY `+order+` LIMIT $1`, limit)
}

func (p *Postgres) Workers(ctx context.Context) ([]Worker, error) {
	ctx, cancel := timeout(ctx)
	defer cancel()

	rows, err := p.pool.Query(ctx, `SELECT w.id, w.capacity, count(t.id), w.state, w.last_heartbeat
		FROM workers w
		LEFT JOIN tasks t ON t.worker_id = w.id AND t.state IN ('DISPATCHED','RUNNING')
		GROUP BY w.id ORDER BY w.id`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Worker, error) {
		var w Worker
		err := r.Scan(&w.ID, &w.Capacity, &w.Load, &w.State, &w.LastHeartbeat)
		return w, err
	})
}

func (p *Postgres) Dispatch(ctx context.Context, term Term, as []Assignment, claimTTL time.Duration) (int, error) {
	if len(as) == 0 {
		return 0, nil
	}
	ids := make([]string, len(as))
	workers := make([]string, len(as))
	for i, a := range as {
		ids[i], workers[i] = a.TaskID, a.WorkerID
	}

	// The whole batch is one statement: every assignment whose task is
	// still PENDING and whose worker is still ALIVE is applied, with a new
	// fence and a claim deadline, and its event written alongside.
	const q = `WITH a AS (
			SELECT * FROM unnest($1::text[], $2::text[]) AS a(task_id, worker_id)
		), d AS (
			UPDATE tasks t SET state = 'DISPATCHED', worker_id = a.worker_id, algorithm = $3,
				fence = t.fence + 1,
				lease_expires_at = now() + $4::bigint * interval '1 microsecond',
				retry_at = NULL, dispatched_at = now(), started_at = NULL, updated_at = now()
			FROM a
			WHERE t.id = a.task_id AND t.state = 'PENDING'
			  AND (t.retry_at IS NULL OR t.retry_at <= now())
			  AND EXISTS (SELECT 1 FROM workers w WHERE w.id = a.worker_id AND w.state = 'ALIVE')
			RETURNING t.id, t.worker_id, t.algorithm, t.fence
		), e AS (
			INSERT INTO task_events (task_id, from_state, to_state, worker_id, algorithm, fence, epoch)
			SELECT id, 'PENDING', 'DISPATCHED', worker_id, algorithm, fence, $5::bigint FROM d
			RETURNING worker_id
		)
		SELECT (SELECT count(*) FROM e),
		       (SELECT coalesce(array_agg(DISTINCT worker_id), '{}') FROM e)`

	var n int
	var woken []string
	err := p.tx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		if err := checkTerm(ctx, tx, term); err != nil {
			return err
		}
		return tx.QueryRow(ctx, q, ids, workers, term.Algorithm, micros(claimTTL), term.Epoch).
			Scan(&n, &woken)
	})
	if err != nil {
		return 0, err
	}
	p.outbox.put(false, woken)
	return n, nil
}

func (p *Postgres) Reap(ctx context.Context, term Term, deadAfter time.Duration, retry Retry) (Reaped, error) {
	// Rows are taken FOR UPDATE SKIP LOCKED: a task some worker is
	// completing or renewing right now is left for the next pass, so the
	// reaper never waits on a worker and cannot deadlock with one.

	// Workers that have gone quiet. A worker heartbeating at this moment
	// holds its row; it is skipped, and is evidently not dead.
	const lost = `WITH s AS (
			SELECT id FROM workers
			WHERE state = 'ALIVE' AND last_heartbeat <= now() - $1::bigint * interval '1 microsecond'
			ORDER BY id FOR UPDATE SKIP LOCKED
		), d AS (
			UPDATE workers w SET state = 'DEAD' FROM s WHERE w.id = s.id RETURNING w.id
		)
		SELECT count(*) FROM d`

	// Dispatches nobody started: the claim deadline passed, or the worker
	// is no longer ALIVE. No attempt was begun, so none is charged.
	const unclaimed = `WITH s AS (
			SELECT t.id, t.worker_id, coalesce(w.state, 'UNKNOWN') AS worker_state
			FROM tasks t LEFT JOIN workers w ON w.id = t.worker_id
			WHERE t.state = 'DISPATCHED'
			  AND (t.lease_expires_at <= now() OR w.state IS DISTINCT FROM 'ALIVE')
			ORDER BY t.id FOR UPDATE OF t SKIP LOCKED
		), r AS (
			UPDATE tasks t SET state = 'PENDING', worker_id = NULL, lease_expires_at = NULL,
				dispatched_at = NULL, updated_at = now()
			FROM s WHERE t.id = s.id
			RETURNING t.id, s.worker_id, s.worker_state, t.algorithm, t.fence
		), e AS (
			INSERT INTO task_events (task_id, from_state, to_state, worker_id, algorithm, fence, epoch, detail)
			SELECT id, 'DISPATCHED', 'PENDING', worker_id, algorithm, fence, $1::bigint,
				CASE WHEN worker_state = 'ALIVE' THEN 'not claimed before the claim deadline'
				     ELSE 'returned unclaimed: worker is ' || worker_state END
			FROM r
		)
		SELECT count(*) FROM r`

	// Attempts whose run lease ran out: the worker died, hung, or lost the
	// database. Back to PENDING after a backoff while attempts remain;
	// otherwise dead-lettered.
	const expired = `WITH s AS (
			SELECT id, worker_id, 'lease expired: worker ' || worker_id || ' stopped renewing it' AS reason
			FROM tasks
			WHERE state = 'RUNNING' AND lease_expires_at <= now()
			ORDER BY id FOR UPDATE SKIP LOCKED
		), r AS (
			UPDATE tasks t SET
				state = CASE WHEN t.attempts < t.max_attempts THEN 'PENDING' ELSE 'FAILED' END,
				worker_id = CASE WHEN t.attempts < t.max_attempts THEN NULL ELSE t.worker_id END,
				retry_at = CASE WHEN t.attempts < t.max_attempts THEN now() + retry_delay(t.attempts,
					$2::bigint * interval '1 microsecond', $3::bigint * interval '1 microsecond') END,
				error = CASE WHEN t.attempts < t.max_attempts THEN NULL ELSE s.reason END,
				last_error = s.reason,
				lease_expires_at = NULL,
				dispatched_at = CASE WHEN t.attempts < t.max_attempts THEN NULL ELSE t.dispatched_at END,
				started_at = CASE WHEN t.attempts < t.max_attempts THEN NULL ELSE t.started_at END,
				finished_at = CASE WHEN t.attempts < t.max_attempts THEN NULL ELSE now() END,
				updated_at = now()
			FROM s WHERE t.id = s.id
			RETURNING t.id, t.state, s.worker_id, t.algorithm, t.fence, t.attempts, t.max_attempts
		), e AS (
			INSERT INTO task_events (task_id, from_state, to_state, worker_id, algorithm, fence, epoch, detail)
			SELECT id, 'RUNNING', state, worker_id, algorithm, fence, $1::bigint,
				format('lease expired on attempt %s of %s; %s', attempts, max_attempts,
				       CASE WHEN state = 'PENDING' THEN 'retrying' ELSE 'dead-lettered' END)
			FROM r
		)
		SELECT count(*) FILTER (WHERE state = 'PENDING'), count(*) FILTER (WHERE state = 'FAILED') FROM r`

	var out Reaped
	err := p.tx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		if err := checkTerm(ctx, tx, term); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, lost, micros(deadAfter)).Scan(&out.WorkersLost); err != nil {
			return fmt.Errorf("mark lost workers: %w", err)
		}
		if err := tx.QueryRow(ctx, unclaimed, term.Epoch).Scan(&out.Unclaimed); err != nil {
			return fmt.Errorf("reclaim unclaimed dispatches: %w", err)
		}
		if err := tx.QueryRow(ctx, expired, term.Epoch, micros(retry.Base), micros(retry.Cap)).
			Scan(&out.Retried, &out.DeadLettered); err != nil {
			return fmt.Errorf("reclaim expired leases: %w", err)
		}
		return nil
	})
	if err != nil {
		return Reaped{}, err
	}
	return out, nil
}

// --- workers ---

func (p *Postgres) RegisterWorker(ctx context.Context, id string, capacity int) error {
	ctx, cancel := timeout(ctx)
	defer cancel()
	_, err := p.pool.Exec(ctx, `INSERT INTO workers (id, capacity) VALUES ($1, $2)
		ON CONFLICT (id) DO UPDATE SET capacity = EXCLUDED.capacity,
			state = 'ALIVE', last_heartbeat = now()`, id, capacity)
	if err == nil {
		p.outbox.put(true, nil)
	}
	return err
}

func (p *Postgres) Heartbeat(ctx context.Context, workerID string, held []Held, runTTL time.Duration) ([]Held, error) {
	ids := make([]string, len(held))
	fences := make([]int64, len(held))
	for i, h := range held {
		ids[i], fences[i] = h.TaskID, h.Fence
	}

	// Renew only what this worker still holds under the fence it was given.
	// Rows are locked in id order, so two transactions renewing overlapping
	// sets can never deadlock.
	const renew = `WITH h AS (
			SELECT * FROM unnest($2::text[], $3::bigint[]) AS h(id, fence)
		), s AS (
			SELECT t.id FROM tasks t JOIN h ON h.id = t.id AND h.fence = t.fence
			WHERE t.worker_id = $1 AND t.state = 'RUNNING'
			ORDER BY t.id FOR UPDATE OF t
		)
		UPDATE tasks t SET lease_expires_at = now() + $4::bigint * interval '1 microsecond'
		FROM s WHERE t.id = s.id
		RETURNING t.id`

	var lost []Held
	err := p.tx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE workers SET last_heartbeat = now(), state = 'ALIVE'
			WHERE id = $1`, workerID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return ErrUnknownWorker
		}
		if len(held) == 0 {
			return nil
		}
		rows, err := tx.Query(ctx, renew, workerID, ids, fences, micros(runTTL))
		if err != nil {
			return err
		}
		renewed, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		ok := make(map[string]bool, len(renewed))
		for _, id := range renewed {
			ok[id] = true
		}
		for _, h := range held {
			if !ok[h.TaskID] {
				lost = append(lost, h)
			}
		}
		return nil
	})
	return lost, err
}

func (p *Postgres) Claim(ctx context.Context, workerID string, max int, runTTL time.Duration) ([]task.Task, error) {
	if max <= 0 {
		return nil, nil
	}
	const q = `WITH s AS (
			SELECT id FROM tasks WHERE worker_id = $1 AND state = 'DISPATCHED'
			ORDER BY seq LIMIT $2 FOR UPDATE SKIP LOCKED
		), c AS (
			UPDATE tasks t SET state = 'RUNNING', attempts = t.attempts + 1,
				lease_expires_at = now() + $3::bigint * interval '1 microsecond',
				started_at = now(), updated_at = now()
			FROM s WHERE t.id = s.id
			RETURNING t.*
		), e AS (
			INSERT INTO task_events (task_id, from_state, to_state, worker_id, algorithm, fence, detail)
			SELECT id, 'DISPATCHED', 'RUNNING', worker_id, algorithm, fence,
				format('attempt %s of %s', attempts, max_attempts)
			FROM c
		)
		SELECT ` + taskColumns + ` FROM c ORDER BY seq`
	return p.tasks(ctx, q, workerID, max, micros(runTTL))
}

func (p *Postgres) Complete(ctx context.Context, workerID string, h Held, result string) error {
	ctx, cancel := timeout(ctx)
	defer cancel()

	const q = `WITH c AS (
			UPDATE tasks SET state = 'COMPLETED', result = $4, error = NULL,
				lease_expires_at = NULL, finished_at = now(), updated_at = now()
			WHERE id = $2 AND fence = $3 AND worker_id = $1 AND state = 'RUNNING'
			RETURNING id, worker_id, algorithm, fence
		), e AS (
			INSERT INTO task_events (task_id, from_state, to_state, worker_id, algorithm, fence, detail)
			SELECT id, 'RUNNING', 'COMPLETED', worker_id, algorithm, fence, $4::text FROM c
			RETURNING 1
		)
		SELECT count(*) FROM e`
	var n int
	if err := p.pool.QueryRow(ctx, q, workerID, h.TaskID, h.Fence, result).Scan(&n); err != nil {
		return err
	}
	if n == 0 {
		return ErrLeaseLost
	}
	p.outbox.put(true, nil)
	return nil
}

func (p *Postgres) Fail(ctx context.Context, workerID string, h Held, msg string, retry Retry) (task.State, error) {
	ctx, cancel := timeout(ctx)
	defer cancel()

	const q = `WITH f AS (
			UPDATE tasks SET
				state = CASE WHEN attempts < max_attempts THEN 'PENDING' ELSE 'FAILED' END,
				worker_id = CASE WHEN attempts < max_attempts THEN NULL ELSE worker_id END,
				retry_at = CASE WHEN attempts < max_attempts THEN now() + retry_delay(attempts,
					$5::bigint * interval '1 microsecond', $6::bigint * interval '1 microsecond') END,
				error = CASE WHEN attempts < max_attempts THEN NULL ELSE $4 END,
				last_error = $4,
				lease_expires_at = NULL,
				dispatched_at = CASE WHEN attempts < max_attempts THEN NULL ELSE dispatched_at END,
				started_at = CASE WHEN attempts < max_attempts THEN NULL ELSE started_at END,
				finished_at = CASE WHEN attempts < max_attempts THEN NULL ELSE now() END,
				updated_at = now()
			WHERE id = $2 AND fence = $3 AND worker_id = $1 AND state = 'RUNNING'
			RETURNING id, state, algorithm, fence, attempts, max_attempts
		), e AS (
			INSERT INTO task_events (task_id, from_state, to_state, worker_id, algorithm, fence, detail)
			SELECT id, 'RUNNING', state, $1::text, algorithm, fence,
				format('attempt %s of %s failed%s: %s', attempts, max_attempts,
				       CASE WHEN state = 'FAILED' THEN '; dead-lettered' ELSE '' END, $4::text)
			FROM f
			RETURNING to_state
		)
		SELECT to_state FROM e`
	var to task.State
	err := p.pool.QueryRow(ctx, q, workerID, h.TaskID, h.Fence, msg, micros(retry.Base), micros(retry.Cap)).Scan(&to)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrLeaseLost
	}
	if err == nil {
		p.outbox.put(true, nil)
	}
	return to, err
}

func (p *Postgres) Leave(ctx context.Context, workerID string) (int, error) {
	// Everything the worker still holds goes back at once rather than
	// waiting out its lease. An attempt it had begun is not charged: the
	// interruption was the worker's doing, not the task's.
	const release = `WITH s AS (
			SELECT id, state FROM tasks
			WHERE worker_id = $1 AND state IN ('DISPATCHED','RUNNING')
			ORDER BY id FOR UPDATE
		), r AS (
			UPDATE tasks t SET state = 'PENDING', worker_id = NULL, lease_expires_at = NULL,
				attempts = CASE WHEN s.state = 'RUNNING' THEN t.attempts - 1 ELSE t.attempts END,
				dispatched_at = NULL, started_at = NULL, updated_at = now()
			FROM s WHERE t.id = s.id
			RETURNING t.id, s.state AS from_state, t.algorithm, t.fence
		), e AS (
			INSERT INTO task_events (task_id, from_state, to_state, worker_id, algorithm, fence, detail)
			SELECT id, from_state, 'PENDING', $1::text, algorithm, fence,
				CASE WHEN from_state = 'RUNNING' THEN 'worker left: attempt interrupted, not counted'
				     ELSE 'worker left before claiming it' END
			FROM r
		)
		SELECT count(*) FROM r`

	var n int
	err := p.tx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `UPDATE workers SET state = 'LEFT' WHERE id = $1`, workerID); err != nil {
			return err
		}
		return tx.QueryRow(ctx, release, workerID).Scan(&n)
	})
	if err == nil && n > 0 {
		p.outbox.put(true, nil)
	}
	return n, err
}
