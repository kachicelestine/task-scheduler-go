package store

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/kachicelestine/task-scheduler-go/internal/pgtest"
	"github.com/kachicelestine/task-scheduler-go/internal/task"
)

// What only the PostgreSQL store can show: migrations, the constraints that
// keep bad rows out whatever the application does, the reporting views, and
// the locking that the leadership fence depends on.

func openPostgres(t *testing.T) (*Postgres, string) {
	t.Helper()
	t.Parallel()
	dsn := pgtest.DSN(t)
	p, err := OpenPostgres(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.Close() })
	return p, dsn
}

func TestMigrateIsIdempotentUnderConcurrency(t *testing.T) {
	t.Parallel()
	dsn := pgtest.DSN(t)
	ctx := context.Background()

	var wg sync.WaitGroup
	applied := make([][]string, 4)
	for i := range applied {
		wg.Go(func() {
			var err error
			if applied[i], err = Migrate(ctx, dsn); err != nil {
				t.Errorf("Migrate: %v", err)
			}
		})
	}
	wg.Wait()

	total := 0
	for _, a := range applied {
		total += len(a)
	}
	ms, _ := loadMigrations()
	if total != len(ms) {
		t.Errorf("four concurrent runs applied %d migrations in all, want %d", total, len(ms))
	}
	if again, err := Migrate(ctx, dsn); err != nil || len(again) != 0 {
		t.Errorf("a fifth run applied %v, %v; want nothing", again, err)
	}
}

// TestMigrateAdoptsAPhase1Database replays history: a database created by the
// Phase 1 coordinator (schema applied, no schema_migrations table, work left
// in flight by a crash) must come up cleanly under Phase 2.
func TestMigrateAdoptsAPhase1Database(t *testing.T) {
	t.Parallel()
	dsn := pgtest.DSN(t)
	ctx := context.Background()

	cfg, _ := pgx.ParseConfig(dsn)
	cfg.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	ms, _ := loadMigrations()
	if _, err := conn.Exec(ctx, ms[0].sql); err != nil {
		t.Fatalf("apply the Phase 1 schema: %v", err)
	}
	if _, err := conn.Exec(ctx, `
		INSERT INTO workers (id, capacity) VALUES ('worker-1', 2);
		INSERT INTO tasks (id, seq, name, state, worker_id, algorithm)
		VALUES ('task-000001', 1, 'interrupted', 'RUNNING', 'worker-1', 'roundrobin');`); err != nil {
		t.Fatal(err)
	}

	p, err := OpenPostgres(ctx, dsn)
	if err != nil {
		t.Fatalf("open a Phase 1 database: %v", err)
	}
	defer p.Close()

	got, err := p.Get(ctx, "task-000001")
	if err != nil || got.State != task.StatePending || got.WorkerID != "" || got.MaxAttempts != task.DefaultMaxAttempts {
		t.Errorf("in-flight Phase 1 task = %+v, %v; want PENDING with defaults", got, err)
	}
	events, _ := p.Events(ctx, "task-000001")
	if len(events) != 1 || events[0].Detail != "requeued by migration 0002" {
		t.Errorf("events = %+v; want the migration's requeue recorded", events)
	}
}

// TestConstraintsRejectBadRows proves the database enforces the model rather
// than storing whatever it is sent.
func TestConstraintsRejectBadRows(t *testing.T) {
	p, _ := openPostgres(t)
	ctx := context.Background()
	if _, err := p.pool.Exec(ctx, `INSERT INTO workers (id, capacity) VALUES ('worker-1', 2)`); err != nil {
		t.Fatal(err)
	}

	for _, c := range []struct{ name, sql string }{
		{"unknown state", `INSERT INTO tasks (id,seq,name,state) VALUES ('x',900,'n','SLEEPING')`},
		{"unknown algorithm", `INSERT INTO tasks (id,seq,name,state,algorithm) VALUES ('x',901,'n','PENDING','random')`},
		{"blank name", `INSERT INTO tasks (id,seq,name,state) VALUES ('x',902,'   ','PENDING')`},
		{"pending task with a worker", `INSERT INTO tasks (id,seq,name,state,worker_id) VALUES ('x',903,'n','PENDING','worker-1')`},
		{"completed task carrying an error", `INSERT INTO tasks (id,seq,name,state,worker_id,error) VALUES ('x',904,'n','COMPLETED','worker-1','boom')`},
		{"task on a worker that does not exist", `INSERT INTO tasks (id,seq,name,state,worker_id,lease_expires_at) VALUES ('x',905,'n','RUNNING','ghost',now())`},
		{"running task without a lease", `INSERT INTO tasks (id,seq,name,state,worker_id) VALUES ('x',906,'n','RUNNING','worker-1')`},
		{"pending task with a lease", `INSERT INTO tasks (id,seq,name,state,lease_expires_at) VALUES ('x',907,'n','PENDING',now())`},
		{"running task with no worker", `INSERT INTO tasks (id,seq,name,state,lease_expires_at) VALUES ('x',908,'n','RUNNING',now())`},
		{"more attempts than allowed", `INSERT INTO tasks (id,seq,name,state,attempts,max_attempts) VALUES ('x',909,'n','PENDING',4,3)`},
		{"backoff on a finished task", `INSERT INTO tasks (id,seq,name,state,result,retry_at) VALUES ('x',910,'n','COMPLETED','ok',now())`},
		{"event with an unknown transition", `INSERT INTO task_events (task_id,to_state) VALUES ('x','SLEEPING')`},
		{"worker with no capacity", `INSERT INTO workers (id,capacity) VALUES ('w',0)`},
		{"worker in an unknown state", `INSERT INTO workers (id,capacity,state) VALUES ('w',1,'ASLEEP')`},
		{"a second leader row", `INSERT INTO leader (id) VALUES (false)`},
		{"two holders for one epoch", `INSERT INTO leader_terms (epoch,holder,began_at,expires_at) VALUES (1,'a',now(),now()), (1,'b',now(),now())`},
	} {
		t.Run(c.name, func(t *testing.T) {
			if _, err := p.pool.Exec(ctx, c.sql); err == nil {
				t.Error("the database accepted a row it should have rejected")
			}
		})
	}
}

func TestLifecycleTimestampsAndViews(t *testing.T) {
	p, _ := openPostgres(t)
	ctx := context.Background()
	f := setup(t, p, "worker-1")

	done := f.create("done", 0)
	h := f.run(done.ID, "worker-1", long)
	if err := p.Complete(ctx, "worker-1", h, "ok"); err != nil {
		t.Fatal(err)
	}
	dead := f.create("dead", 1)
	h = f.run(dead.ID, "worker-1", long)
	if _, err := p.Fail(ctx, "worker-1", h, "boom", noBackoff); err != nil {
		t.Fatal(err)
	}
	lapsed := f.create("lapsed", 0)
	f.run(lapsed.ID, "worker-1", none)
	f.reap(long)

	var dispatched, started, finished bool
	if err := p.pool.QueryRow(ctx, `SELECT dispatched_at IS NOT NULL, started_at IS NOT NULL,
		finished_at IS NOT NULL FROM tasks WHERE id = $1`, done.ID).Scan(&dispatched, &started, &finished); err != nil {
		t.Fatal(err)
	}
	if !dispatched || !started || !finished {
		t.Errorf("timestamps dispatched=%v started=%v finished=%v; the views measure wait and run time from them",
			dispatched, started, finished)
	}

	for _, c := range []struct {
		name, sql string
		want      int
	}{
		{"v_algorithm_stats", `SELECT tasks FROM v_algorithm_stats WHERE algorithm = 'roundrobin'`, 2},
		{"v_dead_letters", `SELECT count(*) FROM v_dead_letters WHERE id = '` + dead.ID + `'`, 1},
		{"v_recoveries", `SELECT count(*) FROM v_recoveries WHERE task_id = '` + lapsed.ID + `'`, 1},
		{"v_worker_throughput", `SELECT completed FROM v_worker_throughput WHERE worker_id = 'worker-1'`, 1},
		{"v_leader_terms", `SELECT count(*) FROM v_leader_terms`, 1},
	} {
		var got int
		if err := p.pool.QueryRow(ctx, c.sql).Scan(&got); err != nil {
			t.Errorf("%s: %v", c.name, err)
		} else if got != c.want {
			t.Errorf("%s = %d, want %d", c.name, got, c.want)
		}
	}
}

// TestTakeoverWaitsForTheDeposedLeadersTransaction checks the property the
// fencing argument rests on. A leader's scheduling transaction holds a share
// lock on the leader row from its term check to its commit. A coordinator
// taking over must update that row, so it waits; every write of the old
// term is therefore ordered before the new term begins.
func TestTakeoverWaitsForTheDeposedLeadersTransaction(t *testing.T) {
	p, _ := openPostgres(t)
	ctx := context.Background()

	old, err := p.Lead(ctx, "coord-a", 300*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if err := checkTerm(ctx, tx, old); err != nil {
		t.Fatalf("checkTerm for a live term: %v", err)
	}

	took := make(chan Term, 1)
	go func() {
		for {
			term, err := p.Lead(ctx, "coord-b", long)
			if err == nil {
				took <- term
				return
			}
			if !errors.Is(err, ErrNotLeader) {
				t.Errorf("Lead: %v", err)
				close(took)
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()

	// The old lease runs out while its transaction is still open. The
	// takeover must not complete until that transaction does.
	select {
	case term := <-took:
		t.Fatalf("coord-b took over (epoch %d) while coord-a's transaction was open", term.Epoch)
	case <-time.After(time.Second):
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case term := <-took:
		if term.Epoch != old.Epoch+1 {
			t.Errorf("new epoch = %d, want %d", term.Epoch, old.Epoch+1)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("coord-b never took over after coord-a's transaction ended")
	}
}

// TestAPausedTransactionCannotBlockATakeover is the other half of the test
// above. A leader that stops in the middle of a scheduling transaction (a
// pause, a partition, a wedged process) never commits, and must not keep the
// leader row locked for ever: the server ends a transaction left idle, which
// releases its locks and discards its writes.
func TestAPausedTransactionCannotBlockATakeover(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dsn := pgtest.DSN(t)

	// The store sets a bound unless the connection string chooses one.
	p, err := OpenPostgres(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	var setting string
	err = p.pool.QueryRow(ctx, `SHOW idle_in_transaction_session_timeout`).Scan(&setting)
	p.Close()
	if err != nil || setting != "5s" {
		t.Errorf("idle_in_transaction_session_timeout = %q, %v; want 5s", setting, err)
	}

	// A short one keeps the test quick.
	p, err = OpenPostgres(ctx, dsn+"&idle_in_transaction_session_timeout=300ms")
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	old, err := p.Lead(ctx, "coord-a", 100*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if err := checkTerm(ctx, tx, old); err != nil {
		t.Fatalf("checkTerm for a live term: %v", err)
	}
	// coord-a stops here, holding the share lock, and never comes back.

	start := time.Now()
	for {
		term, err := p.Lead(ctx, "coord-b", long)
		if err == nil {
			if term.Epoch != old.Epoch+1 {
				t.Errorf("new epoch = %d, want %d", term.Epoch, old.Epoch+1)
			}
			t.Logf("took over %s after the paused transaction began", time.Since(start).Round(time.Millisecond))
			break
		}
		if !errors.Is(err, ErrNotLeader) {
			t.Fatalf("Lead: %v", err)
		}
		if time.Since(start) > 5*time.Second {
			t.Fatal("coord-b never took over from a paused transaction")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if _, err := tx.Exec(ctx, `SELECT 1`); err == nil {
		t.Error("the paused transaction was still open after the takeover")
	}
}

func TestLeaderTermsRecordEveryTerm(t *testing.T) {
	p, _ := openPostgres(t)
	ctx := context.Background()

	for _, step := range []func() error{
		func() error { _, err := p.Lead(ctx, "coord-a", none); return err },
		func() error { _, err := p.Lead(ctx, "coord-b", long); return err },
		func() error { return p.Resign(ctx, "coord-b") },
		func() error { _, err := p.Lead(ctx, "coord-a", long); return err },
	} {
		if err := step(); err != nil {
			t.Fatal(err)
		}
	}

	rows, _ := p.pool.Query(ctx, `SELECT epoch, holder, resigned FROM leader_terms ORDER BY epoch`)
	type term struct {
		Epoch    int64
		Holder   string
		Resigned bool
	}
	got, err := pgx.CollectRows(rows, pgx.RowToStructByPos[term])
	if err != nil {
		t.Fatal(err)
	}
	want := []term{{1, "coord-a", false}, {2, "coord-b", true}, {3, "coord-a", false}}
	if len(got) != len(want) {
		t.Fatalf("leader_terms = %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("term %d = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestRetryDelayStaysWithinItsCeiling(t *testing.T) {
	p, _ := openPostgres(t)
	ctx := context.Background()

	for _, c := range []struct {
		attempts int
		base     time.Duration
		cap      time.Duration
	}{
		{1, time.Second, time.Minute},
		{3, time.Second, time.Minute},
		{10, time.Second, time.Minute}, // capped
		{100, time.Second, time.Hour},  // must not overflow
		{2, 0, time.Minute},            // no backoff at all
	} {
		ceiling := Retry{Base: c.base, Cap: c.cap}.Ceiling(c.attempts)
		var lo, hi float64
		err := p.pool.QueryRow(ctx, `SELECT min(s), max(s) FROM (
				SELECT extract(epoch FROM retry_delay($1, $2::bigint * interval '1 microsecond',
					$3::bigint * interval '1 microsecond'))::float8 AS s
				FROM generate_series(1, 2000)) d`,
			c.attempts, micros(c.base), micros(c.cap)).Scan(&lo, &hi)
		if err != nil {
			t.Fatal(err)
		}
		if lo < 0 || hi > ceiling.Seconds() {
			t.Errorf("retry_delay(%d, %s, %s) ranged %.3fs..%.3fs; want within 0..%s",
				c.attempts, c.base, c.cap, lo, hi, ceiling)
		}
		// Full jitter spreads over the whole window, not a corner of it.
		if ceiling > 0 && hi < ceiling.Seconds()*0.9 {
			t.Errorf("retry_delay(%d, %s, %s) never exceeded %.3fs of a %s window",
				c.attempts, c.base, c.cap, hi, ceiling)
		}
	}
}
