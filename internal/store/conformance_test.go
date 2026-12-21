package store

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"

	"github.com/kachicelestine/task-scheduler-go/internal/task"
)

// The whole point of the Store interface is that the rest of the program
// cannot tell the two implementations apart. So the two implementations are
// held to one test suite, run twice.
//
// The PostgreSQL half skips itself unless TEST_DATABASE_URL is set, so
// `go test ./...` still passes on a machine with no database installed.

func newMemoryForTest(*testing.T) Store { return NewMemory() }

func newPostgresForTest(t *testing.T) Store {
	t.Helper()

	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TEST_DATABASE_URL to run the PostgreSQL tests")
	}

	ctx := context.Background()
	p, err := OpenPostgres(ctx, dsn)
	if err != nil {
		t.Fatalf("open postgres: %v", err)
	}
	// Each test starts from an empty database, including the id sequence, so
	// both backends hand out the same ids and the suite can assert on them.
	if _, err := p.pool.Exec(ctx,
		`TRUNCATE tasks, task_events, workers RESTART IDENTITY CASCADE;
		 ALTER SEQUENCE task_id_seq RESTART WITH 1;`); err != nil {
		t.Fatalf("reset database: %v", err)
	}
	t.Cleanup(func() { p.Close() })
	return p
}

// eachBackend runs fn against every implementation of Store.
func eachBackend(t *testing.T, fn func(t *testing.T, s Store)) {
	t.Helper()
	for name, open := range map[string]func(*testing.T) Store{
		"memory":   newMemoryForTest,
		"postgres": newPostgresForTest,
	} {
		t.Run(name, func(t *testing.T) { fn(t, open(t)) })
	}
}

func TestCreateAssignsOrderedIDsAndPendingState(t *testing.T) {
	eachBackend(t, func(t *testing.T, s Store) {
		ctx := context.Background()

		a, err := s.Create(ctx, "first", "x", 1)
		if err != nil {
			t.Fatal(err)
		}
		b, err := s.Create(ctx, "second", "y", 5)
		if err != nil {
			t.Fatal(err)
		}

		if a.ID != "task-000001" || b.ID != "task-000002" {
			t.Fatalf("ids = %s, %s; want task-000001, task-000002", a.ID, b.ID)
		}
		if a.State != task.StatePending || b.State != task.StatePending {
			t.Errorf("new tasks must start PENDING, got %s and %s", a.State, b.State)
		}
		if a.Priority != 1 || b.Priority != 5 || b.Name != "second" {
			t.Errorf("fields did not round-trip: %+v %+v", a, b)
		}
	})
}

func TestGetUpdateDelete(t *testing.T) {
	eachBackend(t, func(t *testing.T, s Store) {
		ctx := context.Background()
		if err := s.RegisterWorker(ctx, "worker-2", 2); err != nil {
			t.Fatal(err)
		}

		created, err := s.Create(ctx, "job", "payload", 3)
		if err != nil {
			t.Fatal(err)
		}

		got, err := s.Get(ctx, created.ID)
		if err != nil || got.Name != "job" {
			t.Fatalf("Get = %+v, %v", got, err)
		}

		updated, err := s.Update(ctx, created.ID, func(t *task.Task) {
			t.State = task.StateDispatched
			t.WorkerID = "worker-2"
			t.Algorithm = "roundrobin"
		})
		if err != nil {
			t.Fatal(err)
		}
		if updated.State != task.StateDispatched || updated.WorkerID != "worker-2" {
			t.Fatalf("Update = %+v", updated)
		}

		if err := s.Delete(ctx, created.ID); err != nil {
			t.Fatalf("Delete: %v", err)
		}

		// Everything that names a gone task must say so the same way.
		if err := s.Delete(ctx, created.ID); !errors.Is(err, ErrNotFound) {
			t.Errorf("second Delete = %v, want ErrNotFound", err)
		}
		if _, err := s.Get(ctx, created.ID); !errors.Is(err, ErrNotFound) {
			t.Errorf("Get after delete = %v, want ErrNotFound", err)
		}
		if _, err := s.Update(ctx, created.ID, func(*task.Task) {}); !errors.Is(err, ErrNotFound) {
			t.Errorf("Update after delete = %v, want ErrNotFound", err)
		}
	})
}

func TestPendingAndLoadByWorker(t *testing.T) {
	eachBackend(t, func(t *testing.T, s Store) {
		ctx := context.Background()
		if err := s.RegisterWorker(ctx, "worker-1", 2); err != nil {
			t.Fatal(err)
		}

		a, _ := s.Create(ctx, "a", "", 0)
		b, _ := s.Create(ctx, "b", "", 0)
		c, _ := s.Create(ctx, "c", "", 0)

		mustUpdate(t, s, a.ID, func(t *task.Task) {
			t.State = task.StateRunning
			t.WorkerID = "worker-1"
		})
		mustUpdate(t, s, b.ID, func(t *task.Task) {
			t.State = task.StateCompleted
			t.WorkerID = "worker-1"
			t.Result = "done"
		})

		pending, err := s.Pending(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(pending) != 1 || pending[0].ID != c.ID {
			t.Fatalf("Pending = %+v, want just %s", pending, c.ID)
		}

		load, err := s.LoadByWorker(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if load["worker-1"] != 1 { // the COMPLETED task must not count as load
			t.Errorf("worker-1 load = %d, want 1 (terminal tasks are not load)", load["worker-1"])
		}

		all, err := s.List(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(all) != 3 || all[0].ID != a.ID || all[2].ID != c.ID {
			t.Errorf("List is not in submission order: %+v", all)
		}
	})
}

// TestEventLedger is the audit-trail contract: one row per transition, in
// order, and the trail outlives the task it describes.
func TestEventLedger(t *testing.T) {
	eachBackend(t, func(t *testing.T, s Store) {
		ctx := context.Background()
		if err := s.RegisterWorker(ctx, "worker-1", 2); err != nil {
			t.Fatal(err)
		}

		created, err := s.Create(ctx, "audited", "payload", 2)
		if err != nil {
			t.Fatal(err)
		}
		mustUpdate(t, s, created.ID, func(t *task.Task) {
			t.State = task.StateDispatched
			t.WorkerID = "worker-1"
			t.Algorithm = "priority"
		})
		mustUpdate(t, s, created.ID, func(t *task.Task) { t.State = task.StateRunning })
		mustUpdate(t, s, created.ID, func(t *task.Task) {
			t.State = task.StateCompleted
			t.Result = "processed"
		})
		// An update that changes nothing about the state must not be recorded.
		mustUpdate(t, s, created.ID, func(t *task.Task) { t.Priority = 7 })

		want := []struct{ from, to task.State }{
			{"", task.StatePending},
			{task.StatePending, task.StateDispatched},
			{task.StateDispatched, task.StateRunning},
			{task.StateRunning, task.StateCompleted},
		}

		events, err := s.Events(ctx, created.ID)
		if err != nil {
			t.Fatal(err)
		}
		if len(events) != len(want) {
			t.Fatalf("got %d events, want %d: %+v", len(events), len(want), events)
		}
		for i, w := range want {
			if events[i].From != w.from || events[i].To != w.to {
				t.Errorf("event %d = %s->%s, want %s->%s",
					i, events[i].From, events[i].To, w.from, w.to)
			}
		}
		if events[1].Algorithm != "priority" || events[1].WorkerID != "worker-1" {
			t.Errorf("dispatch event lost its attribution: %+v", events[1])
		}

		// Deleting the task appends a final event and erases none of the rest.
		if err := s.Delete(ctx, created.ID); err != nil {
			t.Fatal(err)
		}
		after, err := s.Events(ctx, created.ID)
		if err != nil {
			t.Fatal(err)
		}
		if len(after) != len(want)+1 {
			t.Fatalf("after delete: %d events, want %d", len(after), len(want)+1)
		}
		if last := after[len(after)-1]; last.To != task.StateDeleted {
			t.Errorf("last event = %s, want DELETED", last.To)
		}
	})
}

func TestConcurrentAccessIsSafe(t *testing.T) {
	eachBackend(t, func(t *testing.T, s Store) {
		ctx := context.Background()
		const n = 60

		var wg sync.WaitGroup
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				created, err := s.Create(ctx, "concurrent", "p", 1)
				if err != nil {
					t.Errorf("create: %v", err)
					return
				}
				if _, err := s.Update(ctx, created.ID, func(t *task.Task) {
					t.State = task.StateCompleted
					t.Result = "ok"
				}); err != nil {
					t.Errorf("update: %v", err)
				}
				s.List(ctx)
				s.LoadByWorker(ctx)
			}()
		}
		wg.Wait()

		all, err := s.List(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(all) != n {
			t.Errorf("List has %d tasks, want %d -- ids collided under concurrency", len(all), n)
		}
	})
}

func mustUpdate(t *testing.T, s Store, id string, mutate func(*task.Task)) task.Task {
	t.Helper()
	out, err := s.Update(context.Background(), id, mutate)
	if err != nil {
		t.Fatalf("update %s: %v", id, err)
	}
	return out
}
