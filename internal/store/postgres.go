package store

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kachicelestine/task-scheduler-go/internal/task"
)

// schemaSQL is applied on every start-up. Every statement in it is
// idempotent, so this doubles as the migration: there is nothing to run by
// hand and no way for the code and the schema to drift apart.
//
//go:embed schema.sql
var schemaSQL string

// DefaultDSN is where the coordinator looks for PostgreSQL unless told
// otherwise by -dsn or the DATABASE_URL environment variable.
const DefaultDSN = "postgres://postgres:postgres@localhost:5432/scheduler?sslmode=disable"

// opTimeout caps any single database call. A scheduling loop that blocks
// forever on a database is worse than one that logs an error and retries.
const opTimeout = 5 * time.Second

// taskColumns is the projection every task query shares. NULL is mapped to
// the empty string here rather than in Go, so scanning never needs a
// sql.NullString.
const taskColumns = `id, name, payload, priority, state,
	coalesce(worker_id, ''), coalesce(algorithm, ''),
	coalesce(result, ''), coalesce(error, ''), created_at, updated_at`

// Postgres stores tasks in PostgreSQL: current state in `tasks`, history in
// the append-only `task_events`, and the worker registry in `workers`.
type Postgres struct {
	pool *pgxpool.Pool
	name string
}

// OpenPostgres connects to dsn, applies the schema, and returns a ready store.
func OpenPostgres(ctx context.Context, dsn string) (*Postgres, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse dsn: %w", err)
	}

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("connect to %s: %w", describe(cfg.ConnConfig), err)
	}
	if err := applySchema(ctx, dsn); err != nil {
		pool.Close()
		return nil, err
	}
	return &Postgres{pool: pool, name: "postgres (" + describe(cfg.ConnConfig) + ")"}, nil
}

func describe(c *pgx.ConnConfig) string {
	return fmt.Sprintf("%s@%s:%d", c.Database, c.Host, c.Port)
}

// applySchema runs schema.sql. It uses its own connection in simple-protocol
// mode because the extended protocol refuses to send several statements in
// one round trip.
func applySchema(ctx context.Context, dsn string) error {
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return fmt.Errorf("parse dsn: %w", err)
	}
	cfg.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol

	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return fmt.Errorf("connect for migration: %w", err)
	}
	defer conn.Close(ctx)

	if _, err := conn.Exec(ctx, schemaSQL); err != nil {
		return fmt.Errorf("apply schema: %w", err)
	}
	return nil
}

func (p *Postgres) Backend() string { return p.name }

func (p *Postgres) Close() error { p.pool.Close(); return nil }

// null converts Go's empty string to SQL NULL, which is what the CHECK
// constraints in schema.sql are written against.
func null(s string) any {
	if s == "" {
		return nil
	}
	return s
}

type scanner interface{ Scan(dest ...any) error }

func scanTask(row scanner) (task.Task, error) {
	var t task.Task
	err := row.Scan(&t.ID, &t.Name, &t.Payload, &t.Priority, &t.State,
		&t.WorkerID, &t.Algorithm, &t.Result, &t.Error, &t.CreatedAt, &t.UpdatedAt)
	return t, err
}

func timeout(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, opTimeout)
}

func (p *Postgres) Create(ctx context.Context, name, payload string, priority int) (task.Task, error) {
	ctx, cancel := timeout(ctx)
	defer cancel()

	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return task.Task{}, err
	}
	defer tx.Rollback(ctx)

	// The printable id and the ordering key come from a single nextval, so
	// they can never disagree.
	const q = `WITH n AS (SELECT nextval('task_id_seq') AS seq)
		INSERT INTO tasks (id, seq, name, payload, priority, state)
		SELECT 'task-' || lpad(n.seq::text, 6, '0'), n.seq, $1, $2, $3, 'PENDING' FROM n
		RETURNING ` + taskColumns

	t, err := scanTask(tx.QueryRow(ctx, q, name, payload, priority))
	if err != nil {
		return task.Task{}, fmt.Errorf("insert task: %w", err)
	}
	if err := appendEvent(ctx, tx, t, "", task.StatePending, "submitted"); err != nil {
		return task.Task{}, err
	}
	return t, tx.Commit(ctx)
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

// Update reads the row, applies mutate, writes it back and records the
// transition -- all inside one transaction, with the row locked. Two
// dispatch passes therefore cannot claim the same task.
func (p *Postgres) Update(ctx context.Context, id string, mutate func(*task.Task)) (task.Task, error) {
	ctx, cancel := timeout(ctx)
	defer cancel()

	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return task.Task{}, err
	}
	defer tx.Rollback(ctx)

	current, err := scanTask(tx.QueryRow(ctx,
		`SELECT `+taskColumns+` FROM tasks WHERE id = $1 FOR UPDATE`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return task.Task{}, ErrNotFound
	}
	if err != nil {
		return task.Task{}, err
	}

	before := current.State
	updated := current
	mutate(&updated)

	// The lifecycle timestamps are set from the transition itself rather than
	// by the caller, so they cannot be forgotten or faked. They are what the
	// reporting views measure wait time and run time from.
	const q = `UPDATE tasks SET
			name = $2, payload = $3, priority = $4, state = $5,
			worker_id = $6, algorithm = $7, result = $8, error = $9,
			updated_at = now(),
			dispatched_at = CASE WHEN $5 = 'DISPATCHED' THEN now()
			                     WHEN $5 = 'PENDING'    THEN NULL
			                     ELSE dispatched_at END,
			started_at    = CASE WHEN $5 = 'RUNNING' THEN now()
			                     WHEN $5 = 'PENDING' THEN NULL
			                     ELSE started_at END,
			finished_at   = CASE WHEN $5 IN ('COMPLETED','FAILED') THEN now()
			                     ELSE finished_at END
		WHERE id = $1
		RETURNING ` + taskColumns

	out, err := scanTask(tx.QueryRow(ctx, q, id, updated.Name, updated.Payload,
		updated.Priority, string(updated.State), null(updated.WorkerID),
		null(updated.Algorithm), null(updated.Result), null(updated.Error)))
	if err != nil {
		return task.Task{}, fmt.Errorf("update task: %w", err)
	}

	if out.State != before {
		detail := out.Error
		if out.State == task.StateCompleted {
			detail = out.Result
		}
		if err := appendEvent(ctx, tx, out, before, out.State, detail); err != nil {
			return task.Task{}, err
		}
	}
	return out, tx.Commit(ctx)
}

func (p *Postgres) Delete(ctx context.Context, id string) error {
	ctx, cancel := timeout(ctx)
	defer cancel()

	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	current, err := scanTask(tx.QueryRow(ctx,
		`SELECT `+taskColumns+` FROM tasks WHERE id = $1 FOR UPDATE`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM tasks WHERE id = $1`, id); err != nil {
		return fmt.Errorf("delete task: %w", err)
	}
	// The ledger keeps the record even though the task is gone. This is the
	// reason task_events carries no foreign key to tasks.
	if err := appendEvent(ctx, tx, current, current.State, task.StateDeleted, "deleted by client"); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func appendEvent(ctx context.Context, tx pgx.Tx, t task.Task, from, to task.State, detail string) error {
	const q = `INSERT INTO task_events (task_id, from_state, to_state, worker_id, algorithm, detail)
		VALUES ($1, $2, $3, $4, $5, $6)`
	_, err := tx.Exec(ctx, q, t.ID, null(string(from)), string(to),
		null(t.WorkerID), null(t.Algorithm), null(detail))
	if err != nil {
		return fmt.Errorf("append event: %w", err)
	}
	return nil
}

func (p *Postgres) List(ctx context.Context) ([]task.Task, error) {
	return p.query(ctx, `SELECT `+taskColumns+` FROM tasks ORDER BY seq`)
}

func (p *Postgres) Pending(ctx context.Context) ([]task.Task, error) {
	return p.query(ctx, `SELECT `+taskColumns+` FROM tasks WHERE state = 'PENDING' ORDER BY seq`)
}

func (p *Postgres) query(ctx context.Context, q string, args ...any) ([]task.Task, error) {
	ctx, cancel := timeout(ctx)
	defer cancel()

	rows, err := p.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]task.Task, 0, 16)
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

func (p *Postgres) LoadByWorker(ctx context.Context) (map[string]int, error) {
	ctx, cancel := timeout(ctx)
	defer cancel()

	const q = `SELECT worker_id, count(*) FROM tasks
		WHERE worker_id IS NOT NULL AND state IN ('DISPATCHED','RUNNING')
		GROUP BY worker_id`

	rows, err := p.pool.Query(ctx, q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	load := make(map[string]int)
	for rows.Next() {
		var id string
		var n int
		if err := rows.Scan(&id, &n); err != nil {
			return nil, err
		}
		load[id] = n
	}
	return load, rows.Err()
}

func (p *Postgres) Events(ctx context.Context, taskID string) ([]task.Event, error) {
	ctx, cancel := timeout(ctx)
	defer cancel()

	const q = `SELECT id, task_id, coalesce(from_state,''), to_state,
			coalesce(worker_id,''), coalesce(algorithm,''), coalesce(detail,''), at
		FROM task_events WHERE task_id = $1 ORDER BY id`

	rows, err := p.pool.Query(ctx, q, taskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]task.Event, 0, 8)
	for rows.Next() {
		var e task.Event
		if err := rows.Scan(&e.Seq, &e.TaskID, &e.From, &e.To,
			&e.WorkerID, &e.Algorithm, &e.Detail, &e.At); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func (p *Postgres) RegisterWorker(ctx context.Context, id string, capacity int) error {
	ctx, cancel := timeout(ctx)
	defer cancel()

	const q = `INSERT INTO workers (id, capacity) VALUES ($1, $2)
		ON CONFLICT (id) DO UPDATE SET capacity = EXCLUDED.capacity, last_heartbeat = now()`
	_, err := p.pool.Exec(ctx, q, id, capacity)
	return err
}

func (p *Postgres) Heartbeat(ctx context.Context, id string) error {
	ctx, cancel := timeout(ctx)
	defer cancel()

	_, err := p.pool.Exec(ctx, `UPDATE workers SET last_heartbeat = now() WHERE id = $1`, id)
	return err
}

// RequeueOrphans is what makes a coordinator restart safe. Anything that was
// DISPATCHED or RUNNING when the process died has no worker executing it any
// more, so it goes back to PENDING and the ledger records why. Phase 3 runs
// the same recovery when a heartbeat goes stale rather than at start-up.
func (p *Postgres) RequeueOrphans(ctx context.Context) (int, error) {
	ctx, cancel := timeout(ctx)
	defer cancel()

	const q = `WITH orphans AS (
			SELECT id, state, algorithm FROM tasks WHERE state IN ('DISPATCHED','RUNNING')
		), requeued AS (
			UPDATE tasks t SET state = 'PENDING', worker_id = NULL,
				updated_at = now(), dispatched_at = NULL, started_at = NULL
			FROM orphans o WHERE t.id = o.id
			RETURNING t.id, o.state AS from_state, o.algorithm
		)
		INSERT INTO task_events (task_id, from_state, to_state, algorithm, detail)
		SELECT id, from_state, 'PENDING', algorithm, 'requeued after coordinator restart'
		FROM requeued`

	tag, err := p.pool.Exec(ctx, q)
	if err != nil {
		return 0, fmt.Errorf("requeue orphans: %w", err)
	}
	return int(tag.RowsAffected()), nil
}
