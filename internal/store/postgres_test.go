package store

import (
	"context"
	"testing"

	"github.com/kachicelestine/task-scheduler-go/internal/task"
)

// These tests exercise what only the PostgreSQL backend can do: durable
// recovery, the lifecycle timestamps the reporting views are built on, and
// the constraints that stop bad rows reaching the table in the first place.

func TestRequeueOrphansAfterRestart(t *testing.T) {
	s := newPostgresForTest(t)
	ctx := context.Background()

	if err := s.RegisterWorker(ctx, "worker-1", 2); err != nil {
		t.Fatal(err)
	}
	inFlight, _ := s.Create(ctx, "interrupted", "x", 1)
	finished, _ := s.Create(ctx, "already-done", "x", 1)
	mustUpdate(t, s, inFlight.ID, func(t *task.Task) {
		t.State = task.StateRunning
		t.WorkerID = "worker-1"
		t.Algorithm = "roundrobin"
	})
	mustUpdate(t, s, finished.ID, func(t *task.Task) {
		t.State = task.StateCompleted
		t.WorkerID = "worker-1"
		t.Result = "done"
	})

	// This is what a coordinator restart does.
	n, err := s.RequeueOrphans(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("requeued %d tasks, want 1", n)
	}

	back, err := s.Get(ctx, inFlight.ID)
	if err != nil {
		t.Fatal(err)
	}
	if back.State != task.StatePending || back.WorkerID != "" {
		t.Errorf("orphan = %s on %q, want PENDING with no worker", back.State, back.WorkerID)
	}

	done, _ := s.Get(ctx, finished.ID)
	if done.State != task.StateCompleted {
		t.Errorf("a finished task must not be disturbed by recovery, got %s", done.State)
	}

	events, _ := s.Events(ctx, inFlight.ID)
	last := events[len(events)-1]
	if last.Detail != "requeued after coordinator restart" {
		t.Errorf("recovery was not recorded in the ledger: %+v", last)
	}
}

func TestLifecycleTimestampsArePopulated(t *testing.T) {
	s := newPostgresForTest(t)
	ctx := context.Background()
	p := s.(*Postgres)

	if err := s.RegisterWorker(ctx, "worker-1", 2); err != nil {
		t.Fatal(err)
	}
	created, _ := s.Create(ctx, "timed", "x", 1)
	mustUpdate(t, s, created.ID, func(t *task.Task) {
		t.State = task.StateDispatched
		t.WorkerID = "worker-1"
		t.Algorithm = "leastloaded"
	})
	mustUpdate(t, s, created.ID, func(t *task.Task) { t.State = task.StateRunning })
	mustUpdate(t, s, created.ID, func(t *task.Task) {
		t.State = task.StateCompleted
		t.Result = "ok"
	})

	var dispatched, started, finished bool
	err := p.pool.QueryRow(ctx, `SELECT dispatched_at IS NOT NULL, started_at IS NOT NULL,
		finished_at IS NOT NULL FROM tasks WHERE id = $1`, created.ID).
		Scan(&dispatched, &started, &finished)
	if err != nil {
		t.Fatal(err)
	}
	if !dispatched || !started || !finished {
		t.Errorf("timestamps dispatched=%v started=%v finished=%v; the reporting "+
			"views measure wait and run time from these", dispatched, started, finished)
	}

	// And the views the report is built on must actually return this task.
	var rows int
	if err := p.pool.QueryRow(ctx,
		`SELECT count(*) FROM v_algorithm_stats WHERE algorithm = 'leastloaded'`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 1 {
		t.Errorf("v_algorithm_stats returned %d rows for leastloaded, want 1", rows)
	}
}

// TestConstraintsRejectBadRows proves the database is enforcing the model, not
// merely storing whatever the application sends it.
func TestConstraintsRejectBadRows(t *testing.T) {
	s := newPostgresForTest(t)
	ctx := context.Background()
	p := s.(*Postgres)

	cases := []struct {
		name string
		sql  string
	}{
		{"unknown state", `INSERT INTO tasks (id,seq,name,state) VALUES ('x',900,'n','SLEEPING')`},
		{"unknown algorithm", `INSERT INTO tasks (id,seq,name,state,algorithm) VALUES ('x',901,'n','PENDING','random')`},
		{"blank name", `INSERT INTO tasks (id,seq,name,state) VALUES ('x',902,'   ','PENDING')`},
		{"pending task with a worker", `INSERT INTO tasks (id,seq,name,state,worker_id) VALUES ('x',903,'n','PENDING','worker-1')`},
		{"completed task carrying an error", `INSERT INTO tasks (id,seq,name,state,worker_id,error) VALUES ('x',904,'n','COMPLETED','worker-1','boom')`},
		{"task on a worker that does not exist", `INSERT INTO tasks (id,seq,name,state,worker_id) VALUES ('x',905,'n','RUNNING','ghost')`},
		{"event with an unknown transition", `INSERT INTO task_events (task_id,to_state) VALUES ('x','SLEEPING')`},
		{"worker with no capacity", `INSERT INTO workers (id,capacity) VALUES ('w',0)`},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if _, err := p.pool.Exec(ctx, c.sql); err == nil {
				t.Error("the database accepted a row it should have rejected")
			}
		})
	}
}

// TestLedgerSurvivesWorkerRemoval checks the ON DELETE SET NULL decision:
// retiring a worker must not delete the record of the work it did.
func TestLedgerSurvivesWorkerRemoval(t *testing.T) {
	s := newPostgresForTest(t)
	ctx := context.Background()
	p := s.(*Postgres)

	if err := s.RegisterWorker(ctx, "worker-9", 2); err != nil {
		t.Fatal(err)
	}
	created, _ := s.Create(ctx, "orphaned-by-retirement", "x", 1)
	mustUpdate(t, s, created.ID, func(t *task.Task) {
		t.State = task.StateCompleted
		t.WorkerID = "worker-9"
		t.Result = "done"
	})

	if _, err := p.pool.Exec(ctx, `DELETE FROM workers WHERE id = 'worker-9'`); err != nil {
		t.Fatalf("retiring a worker should be allowed: %v", err)
	}

	still, err := s.Get(ctx, created.ID)
	if err != nil {
		t.Fatalf("the task must survive its worker: %v", err)
	}
	if still.State != task.StateCompleted {
		t.Errorf("state = %s, want COMPLETED", still.State)
	}
	events, _ := s.Events(ctx, created.ID)
	if len(events) == 0 {
		t.Error("the ledger must survive its worker too")
	}
}
