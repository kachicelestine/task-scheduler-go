package store

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kachicelestine/task-scheduler-go/internal/pgtest"
	"github.com/kachicelestine/task-scheduler-go/internal/task"
)

// The rest of the program must not be able to tell the two stores apart, so
// both are held to one suite. The PostgreSQL half runs only when
// TEST_DATABASE_URL is set, each test in a schema of its own.
//
// Leases are made to expire deterministically, without sleeping, by granting
// them for zero time: a lease expires once the store's clock reaches its
// deadline, and the next call always sees a clock at or past it.

const (
	long = time.Hour // a lease, or a heartbeat limit, that cannot run out during a test
	none = 0         // a lease that has already run out by the next call
)

var noBackoff = Retry{}

func eachBackend(t *testing.T, fn func(t *testing.T, s Store)) {
	t.Helper()
	t.Run("memory", func(t *testing.T) {
		t.Parallel()
		fn(t, NewMemory())
	})
	t.Run("postgres", func(t *testing.T) {
		t.Parallel()
		p, err := OpenPostgres(context.Background(), pgtest.DSN(t))
		if err != nil {
			t.Fatalf("open postgres: %v", err)
		}
		t.Cleanup(func() { p.Close() })
		fn(t, p)
	})
}

// fixture is a store with one leader and the given workers registered.
type fixture struct {
	t    *testing.T
	s    Store
	ctx  context.Context
	term Term
}

func setup(t *testing.T, s Store, workers ...string) *fixture {
	t.Helper()
	ctx := context.Background()
	term, err := s.Lead(ctx, "coord-a", long)
	if err != nil {
		t.Fatalf("Lead: %v", err)
	}
	for _, w := range workers {
		if err := s.RegisterWorker(ctx, w, 2); err != nil {
			t.Fatal(err)
		}
	}
	return &fixture{t: t, s: s, ctx: ctx, term: term}
}

func (f *fixture) create(name string, maxAttempts int) task.Task {
	f.t.Helper()
	tk, err := f.s.Create(f.ctx, NewTask{Name: name, Payload: "p", MaxAttempts: maxAttempts})
	if err != nil {
		f.t.Fatal(err)
	}
	return tk
}

func (f *fixture) dispatch(id, worker string, claimTTL time.Duration) {
	f.t.Helper()
	n, err := f.s.Dispatch(f.ctx, f.term, []Assignment{{TaskID: id, WorkerID: worker}}, claimTTL)
	if err != nil || n != 1 {
		f.t.Fatalf("Dispatch(%s → %s) = %d, %v; want 1, nil", id, worker, n, err)
	}
}

// run dispatches a task and has the worker claim it, returning what the
// worker would hold.
func (f *fixture) run(id, worker string, runTTL time.Duration) Held {
	f.t.Helper()
	f.dispatch(id, worker, long)
	got, err := f.s.Claim(f.ctx, worker, 1, runTTL)
	if err != nil || len(got) != 1 || got[0].ID != id {
		f.t.Fatalf("Claim = %+v, %v; want just %s", got, err, id)
	}
	return Held{TaskID: id, Fence: got[0].Fence}
}

func (f *fixture) get(id string) task.Task {
	f.t.Helper()
	tk, err := f.s.Get(f.ctx, id)
	if err != nil {
		f.t.Fatal(err)
	}
	return tk
}

func (f *fixture) reap(deadAfter time.Duration) Reaped {
	f.t.Helper()
	r, err := f.s.Reap(f.ctx, f.term, deadAfter, noBackoff)
	if err != nil {
		f.t.Fatal(err)
	}
	return r
}

// --- clients ---

func TestCreateAssignsOrderedIDsAndDefaults(t *testing.T) {
	eachBackend(t, func(t *testing.T, s Store) {
		ctx := context.Background()
		a, err := s.Create(ctx, NewTask{Name: "first", Payload: "x", Priority: 1})
		if err != nil {
			t.Fatal(err)
		}
		b, err := s.Create(ctx, NewTask{Name: "second", Priority: 5, MaxAttempts: 7})
		if err != nil {
			t.Fatal(err)
		}
		if a.ID != "task-000001" || b.ID != "task-000002" {
			t.Fatalf("ids = %s, %s; want task-000001, task-000002", a.ID, b.ID)
		}
		if a.State != task.StatePending || a.Attempts != 0 || a.Fence != 0 {
			t.Errorf("new task = %+v; want PENDING, no attempts, fence 0", a)
		}
		if a.MaxAttempts != task.DefaultMaxAttempts || b.MaxAttempts != 7 {
			t.Errorf("max attempts = %d, %d; want %d, 7", a.MaxAttempts, b.MaxAttempts, task.DefaultMaxAttempts)
		}
		if b.Priority != 5 || b.Name != "second" || a.Payload != "x" {
			t.Errorf("fields did not round-trip: %+v %+v", a, b)
		}
	})
}

func TestCreateRefusesInvalidTasks(t *testing.T) {
	eachBackend(t, func(t *testing.T, s Store) {
		for _, nt := range []NewTask{
			{Name: "   "},
			{Name: "x", MaxAttempts: -1},
			{Name: "x", MaxAttempts: MaxAttemptsLimit + 1},
		} {
			if _, err := s.Create(context.Background(), nt); !errors.Is(err, ErrInvalid) {
				t.Errorf("Create(%+v) = %v, want ErrInvalid", nt, err)
			}
		}
	})
}

func TestGetListDelete(t *testing.T) {
	eachBackend(t, func(t *testing.T, s Store) {
		f := setup(t, s, "w1")
		a := f.create("a", 0)
		b := f.create("b", 0)
		c := f.create("c", 0)
		f.dispatch(b.ID, "w1", long)

		all, err := s.List(f.ctx, ListOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if len(all) != 3 || all[0].ID != c.ID || all[2].ID != a.ID {
			t.Errorf("List is not newest first: %+v", ids(all))
		}
		pending, _ := s.List(f.ctx, ListOptions{State: task.StatePending})
		if len(pending) != 2 || pending[0].ID != c.ID || pending[1].ID != a.ID {
			t.Errorf("List(PENDING) = %v, want [%s %s]", ids(pending), c.ID, a.ID)
		}
		if one, _ := s.List(f.ctx, ListOptions{Limit: 1}); len(one) != 1 || one[0].ID != c.ID {
			t.Errorf("List(limit 1) = %v, want [%s]", ids(one), c.ID)
		}
		counts, err := s.Counts(f.ctx)
		if err != nil || counts[task.StatePending] != 2 || counts[task.StateDispatched] != 1 || len(counts) != 2 {
			t.Errorf("Counts = %v, %v; want 2 PENDING and 1 DISPATCHED", counts, err)
		}

		if err := s.Delete(f.ctx, a.ID); err != nil {
			t.Fatal(err)
		}
		if err := s.Delete(f.ctx, a.ID); !errors.Is(err, ErrNotFound) {
			t.Errorf("second Delete = %v, want ErrNotFound", err)
		}
		if _, err := s.Get(f.ctx, a.ID); !errors.Is(err, ErrNotFound) {
			t.Errorf("Get after Delete = %v, want ErrNotFound", err)
		}
		if _, err := s.Retry(f.ctx, a.ID); !errors.Is(err, ErrNotFound) {
			t.Errorf("Retry after Delete = %v, want ErrNotFound", err)
		}
	})
}

// TestEventLedger is the audit-trail contract: one event per transition, in
// order, attributed to the worker, the fence and the term, and outliving the
// task it describes.
func TestEventLedger(t *testing.T) {
	eachBackend(t, func(t *testing.T, s Store) {
		f := setup(t, s, "w1")
		tk := f.create("audited", 0)
		h := f.run(tk.ID, "w1", long)
		if err := s.Complete(f.ctx, "w1", h, "processed"); err != nil {
			t.Fatal(err)
		}
		if err := s.Delete(f.ctx, tk.ID); err != nil {
			t.Fatal(err)
		}

		want := []struct {
			from, to task.State
			worker   string
			epoch    int64
			detail   string
		}{
			{"", task.StatePending, "", 0, "submitted"},
			{task.StatePending, task.StateDispatched, "w1", f.term.Epoch, ""},
			{task.StateDispatched, task.StateRunning, "w1", 0, "attempt 1 of 3"},
			{task.StateRunning, task.StateCompleted, "w1", 0, "processed"},
			{task.StateCompleted, task.StateDeleted, "w1", 0, "deleted by client"},
		}
		events, err := s.Events(f.ctx, tk.ID)
		if err != nil {
			t.Fatal(err)
		}
		if len(events) != len(want) {
			t.Fatalf("got %d events, want %d: %+v", len(events), len(want), events)
		}
		for i, w := range want {
			e := events[i]
			if e.From != w.from || e.To != w.to || e.WorkerID != w.worker || e.Epoch != w.epoch || e.Detail != w.detail {
				t.Errorf("event %d = %s→%s worker=%q epoch=%d detail=%q; want %s→%s worker=%q epoch=%d detail=%q",
					i, e.From, e.To, e.WorkerID, e.Epoch, e.Detail, w.from, w.to, w.worker, w.epoch, w.detail)
			}
			if i > 0 && e.Fence != 1 {
				t.Errorf("event %d fence = %d, want 1", i, e.Fence)
			}
		}
		if events[1].Algorithm != f.term.Algorithm {
			t.Errorf("dispatch event algorithm = %q, want %q", events[1].Algorithm, f.term.Algorithm)
		}
	})
}

// --- leadership ---

func TestLeadershipLease(t *testing.T) {
	eachBackend(t, func(t *testing.T, s Store) {
		ctx := context.Background()

		a, err := s.Lead(ctx, "coord-a", long)
		if err != nil || a.Holder != "coord-a" || a.Epoch != 1 {
			t.Fatalf("first Lead = %+v, %v; want coord-a at epoch 1", a, err)
		}
		if cur, err := s.Lead(ctx, "coord-b", long); !errors.Is(err, ErrNotLeader) || cur.Holder != "coord-a" {
			t.Fatalf("Lead by a follower = %+v, %v; want ErrNotLeader naming coord-a", cur, err)
		}
		renewed, err := s.Lead(ctx, "coord-a", long)
		if err != nil || renewed.Epoch != 1 || !renewed.ExpiresAt.After(time.Now().Add(long/2)) {
			t.Fatalf("renewal = %+v, %v; want the same epoch, extended", renewed, err)
		}

		// coord-a's lease runs out; coord-b takes over under a new epoch.
		if _, err := s.Lead(ctx, "coord-a", none); err != nil {
			t.Fatal(err)
		}
		b, err := s.Lead(ctx, "coord-b", long)
		if err != nil || b.Holder != "coord-b" || b.Epoch != 2 {
			t.Fatalf("takeover = %+v, %v; want coord-b at epoch 2", b, err)
		}

		// Resigning hands over at once, and the epoch rises again.
		if err := s.Resign(ctx, "coord-b"); err != nil {
			t.Fatal(err)
		}
		a2, err := s.Lead(ctx, "coord-a", long)
		if err != nil || a2.Epoch != 3 {
			t.Fatalf("Lead after Resign = %+v, %v; want epoch 3", a2, err)
		}

		// A holder whose own lease lapsed gets a new epoch on its way back:
		// anything it did under the old one may already have been refused.
		if _, err := s.Lead(ctx, "coord-a", none); err != nil {
			t.Fatal(err)
		}
		a3, err := s.Lead(ctx, "coord-a", long)
		if err != nil || a3.Epoch != 4 {
			t.Fatalf("re-acquire after lapse = %+v, %v; want epoch 4", a3, err)
		}

		c, err := s.Cluster(ctx, long)
		if err != nil || c.Leader.Holder != "coord-a" || c.Leader.Epoch != 4 {
			t.Errorf("Cluster = %+v, %v; want coord-a at epoch 4", c, err)
		}
	})
}

func TestDeposedLeaderIsFenced(t *testing.T) {
	eachBackend(t, func(t *testing.T, s Store) {
		ctx := context.Background()
		old, err := s.Lead(ctx, "coord-a", none) // runs out at once
		if err != nil {
			t.Fatal(err)
		}
		if err := s.RegisterWorker(ctx, "w1", 2); err != nil {
			t.Fatal(err)
		}
		tk, _ := s.Create(ctx, NewTask{Name: "contested"})

		// Before anyone takes over, an expired term already writes nothing.
		if _, err := s.Dispatch(ctx, old, []Assignment{{tk.ID, "w1"}}, long); !errors.Is(err, ErrNotLeader) {
			t.Fatalf("Dispatch under an expired term = %v, want ErrNotLeader", err)
		}
		if _, err := s.Lead(ctx, "coord-b", long); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Dispatch(ctx, old, []Assignment{{tk.ID, "w1"}}, long); !errors.Is(err, ErrNotLeader) {
			t.Errorf("Dispatch by the deposed leader = %v, want ErrNotLeader", err)
		}
		if _, err := s.Reap(ctx, old, none, noBackoff); !errors.Is(err, ErrNotLeader) {
			t.Errorf("Reap by the deposed leader = %v, want ErrNotLeader", err)
		}
		if got, _ := s.Get(ctx, tk.ID); got.State != task.StatePending || got.Fence != 0 {
			t.Errorf("task = %s fence %d; the deposed leader must have changed nothing", got.State, got.Fence)
		}

		// coord-a wins the lease back. Work it began under its first term is
		// still refused: the holder matches, the epoch does not.
		if err := s.Resign(ctx, "coord-b"); err != nil {
			t.Fatal(err)
		}
		again, err := s.Lead(ctx, "coord-a", long)
		if err != nil || again.Epoch != old.Epoch+2 {
			t.Fatalf("Lead = %+v, %v; want coord-a back at epoch %d", again, err, old.Epoch+2)
		}
		if _, err := s.Dispatch(ctx, old, []Assignment{{tk.ID, "w1"}}, long); !errors.Is(err, ErrNotLeader) {
			t.Errorf("Dispatch under coord-a's earlier term = %v, want ErrNotLeader", err)
		}
		if n, err := s.Dispatch(ctx, again, []Assignment{{tk.ID, "w1"}}, long); err != nil || n != 1 {
			t.Errorf("Dispatch under coord-a's current term = %d, %v; want 1", n, err)
		}
	})
}

func TestAlgorithmIsClusterWide(t *testing.T) {
	eachBackend(t, func(t *testing.T, s Store) {
		ctx := context.Background()
		if term, _ := s.Lead(ctx, "coord-a", long); term.Algorithm != "roundrobin" {
			t.Fatalf("default algorithm = %q, want roundrobin", term.Algorithm)
		}
		if err := s.SetAlgorithm(ctx, "leastloaded"); err != nil {
			t.Fatal(err)
		}
		if term, _ := s.Lead(ctx, "coord-a", long); term.Algorithm != "leastloaded" {
			t.Errorf("after SetAlgorithm, renewal carries %q; want leastloaded", term.Algorithm)
		}
	})
}

func TestClusterListsLiveCoordinators(t *testing.T) {
	eachBackend(t, func(t *testing.T, s Store) {
		ctx := context.Background()
		for _, id := range []string{"coord-b", "coord-a"} {
			if err := s.Announce(ctx, id, id+":8080"); err != nil {
				t.Fatal(err)
			}
		}
		c, err := s.Cluster(ctx, long)
		if err != nil {
			t.Fatal(err)
		}
		if len(c.Coordinators) != 2 || c.Coordinators[0].ID != "coord-a" || c.Coordinators[0].Addr != "coord-a:8080" {
			t.Errorf("coordinators = %+v", c.Coordinators)
		}
		if c.Leader.Holder != "" {
			t.Errorf("nobody has led yet, but Cluster reports %q", c.Leader.Holder)
		}
		if c, _ := s.Cluster(ctx, none); len(c.Coordinators) != 0 {
			t.Errorf("Cluster(seen within 0) = %+v, want none", c.Coordinators)
		}
	})
}

// --- dispatch and claim ---

func TestDispatchAppliesOnlyValidAssignments(t *testing.T) {
	eachBackend(t, func(t *testing.T, s Store) {
		f := setup(t, s, "w1", "w2")
		a := f.create("a", 0)
		b := f.create("b", 0)
		c := f.create("c", 0)
		if _, err := s.Leave(f.ctx, "w2"); err != nil {
			t.Fatal(err)
		}

		n, err := s.Dispatch(f.ctx, f.term, []Assignment{
			{a.ID, "w1"},
			{b.ID, "w2"},        // worker has left
			{c.ID, "w-unknown"}, // worker never existed
			{"task-999999", "w1"},
		}, long)
		if err != nil || n != 1 {
			t.Fatalf("Dispatch = %d, %v; want 1 applied", n, err)
		}
		got := f.get(a.ID)
		if got.State != task.StateDispatched || got.WorkerID != "w1" || got.Fence != 1 || got.LeaseExpiresAt.IsZero() {
			t.Errorf("dispatched task = %+v", got)
		}
		if f.get(b.ID).State != task.StatePending || f.get(c.ID).State != task.StatePending {
			t.Error("tasks assigned to unavailable workers must stay PENDING")
		}

		// A task already dispatched is not dispatched again.
		if n, _ := s.Dispatch(f.ctx, f.term, []Assignment{{a.ID, "w1"}}, long); n != 0 {
			t.Errorf("re-dispatching a DISPATCHED task applied %d, want 0", n)
		}

		ws, err := s.Workers(f.ctx)
		if err != nil || len(ws) != 2 || ws[0].Load != 1 || ws[1].State != WorkerLeft {
			t.Errorf("Workers = %+v, %v", ws, err)
		}
	})
}

func TestDispatchableOrder(t *testing.T) {
	eachBackend(t, func(t *testing.T, s Store) {
		ctx := context.Background()
		low, _ := s.Create(ctx, NewTask{Name: "low", Priority: 1})
		high, _ := s.Create(ctx, NewTask{Name: "high", Priority: 9})
		mid, _ := s.Create(ctx, NewTask{Name: "mid", Priority: 9})

		fifo, _ := s.Dispatchable(ctx, 10, false)
		if got := ids(fifo); len(got) != 3 || got[0] != low.ID || got[2] != mid.ID {
			t.Errorf("Dispatchable(fifo) = %v", got)
		}
		urgent, _ := s.Dispatchable(ctx, 2, true)
		if got := ids(urgent); len(got) != 2 || got[0] != high.ID || got[1] != mid.ID {
			t.Errorf("Dispatchable(priority, 2) = %v, want [%s %s]", got, high.ID, mid.ID)
		}
	})
}

func TestClaimStartsAnAttempt(t *testing.T) {
	eachBackend(t, func(t *testing.T, s Store) {
		f := setup(t, s, "w1", "w2")
		a := f.create("a", 0)
		b := f.create("b", 0)
		c := f.create("c", 0)
		for _, id := range []string{a.ID, b.ID, c.ID} {
			f.dispatch(id, "w1", long)
		}

		if got, _ := s.Claim(f.ctx, "w2", 5, long); len(got) != 0 {
			t.Fatalf("w2 claimed %v, which were dispatched to w1", ids(got))
		}
		got, err := s.Claim(f.ctx, "w1", 2, long)
		if err != nil || len(got) != 2 || got[0].ID != a.ID || got[1].ID != b.ID {
			t.Fatalf("Claim(2) = %v, %v; want [%s %s]", ids(got), err, a.ID, b.ID)
		}
		if got[0].State != task.StateRunning || got[0].Attempts != 1 || got[0].Fence != 1 {
			t.Errorf("claimed task = %+v; want RUNNING, attempt 1, fence 1", got[0])
		}
		if rest, _ := s.Claim(f.ctx, "w1", 5, long); len(rest) != 1 || rest[0].ID != c.ID {
			t.Errorf("second Claim = %v, want [%s]", ids(rest), c.ID)
		}
	})
}

// --- fencing ---

func TestOnlyTheCurrentHolderCanRecordAnOutcome(t *testing.T) {
	eachBackend(t, func(t *testing.T, s Store) {
		f := setup(t, s, "w1", "w2")
		tk := f.create("fenced", 0)
		h := f.run(tk.ID, "w1", long)

		stale := Held{TaskID: tk.ID, Fence: h.Fence - 1}
		if err := s.Complete(f.ctx, "w1", stale, "x"); !errors.Is(err, ErrLeaseLost) {
			t.Errorf("Complete with a stale fence = %v, want ErrLeaseLost", err)
		}
		if err := s.Complete(f.ctx, "w2", h, "x"); !errors.Is(err, ErrLeaseLost) {
			t.Errorf("Complete by another worker = %v, want ErrLeaseLost", err)
		}
		if _, err := s.Fail(f.ctx, "w2", h, "x", noBackoff); !errors.Is(err, ErrLeaseLost) {
			t.Errorf("Fail by another worker = %v, want ErrLeaseLost", err)
		}
		if err := s.Complete(f.ctx, "w1", h, "done"); err != nil {
			t.Fatalf("Complete by the holder = %v", err)
		}
		if err := s.Complete(f.ctx, "w1", h, "again"); !errors.Is(err, ErrLeaseLost) {
			t.Errorf("a second Complete = %v, want ErrLeaseLost", err)
		}
		if got := f.get(tk.ID); got.State != task.StateCompleted || got.Result != "done" || !got.LeaseExpiresAt.IsZero() {
			t.Errorf("task = %+v; want COMPLETED with the first result and no lease", got)
		}
	})
}

// TestZombieAttemptCannotOverwriteItsReplacement is the scenario the fence
// exists for. An attempt stalls past its lease, the task is run again, and
// the stalled attempt then wakes up and reports. The new attempt is on the
// same worker (say it restarted under the same ID), so the worker check
// cannot tell the two apart; only the fence can.
func TestZombieAttemptCannotOverwriteItsReplacement(t *testing.T) {
	eachBackend(t, func(t *testing.T, s Store) {
		f := setup(t, s, "w1")
		tk := f.create("contested", 0)

		zombie := f.run(tk.ID, "w1", none) // the attempt stalls; its lease runs out
		if r := f.reap(long); r.Retried != 1 {
			t.Fatalf("Reap = %+v, want 1 retried", r)
		}
		replacement := f.run(tk.ID, "w1", none) // run again, on the same worker
		if replacement.Fence <= zombie.Fence {
			t.Fatalf("fence did not rise: %d then %d", zombie.Fence, replacement.Fence)
		}

		if err := s.Complete(f.ctx, "w1", zombie, "stale"); !errors.Is(err, ErrLeaseLost) {
			t.Errorf("zombie Complete = %v, want ErrLeaseLost", err)
		}
		if _, err := s.Fail(f.ctx, "w1", zombie, "stale", noBackoff); !errors.Is(err, ErrLeaseLost) {
			t.Errorf("zombie Fail = %v, want ErrLeaseLost", err)
		}
		// The zombie's heartbeat must neither keep the task nor renew the
		// replacement's lease, which was granted for no time at all.
		lost, err := s.Heartbeat(f.ctx, "w1", []Held{zombie}, long)
		if err != nil || len(lost) != 1 {
			t.Errorf("zombie Heartbeat lost = %v, %v; want its one task", lost, err)
		}
		if r := f.reap(long); r.Retried != 1 {
			t.Errorf("Reap = %+v; the zombie's heartbeat renewed the replacement's lease", r)
		}

		last := f.run(tk.ID, "w1", long)
		if err := s.Complete(f.ctx, "w1", last, "fresh"); err != nil {
			t.Fatal(err)
		}
		got := f.get(tk.ID)
		if got.Result != "fresh" || got.Attempts != 3 || got.Fence != 3 {
			t.Errorf("task = %+v; want the third attempt's result under fence 3", got)
		}
	})
}

// --- leases and recovery ---

func TestHeartbeatRenewsLeases(t *testing.T) {
	eachBackend(t, func(t *testing.T, s Store) {
		f := setup(t, s, "w1")
		tk := f.create("renewed", 0)
		h := f.run(tk.ID, "w1", none) // would expire at once...

		lost, err := s.Heartbeat(f.ctx, "w1", []Held{h, {TaskID: "task-999999", Fence: 1}}, long)
		if err != nil {
			t.Fatal(err)
		}
		if len(lost) != 1 || lost[0].TaskID != "task-999999" {
			t.Errorf("lost = %v, want only the task w1 never held", lost)
		}
		if r := f.reap(long); r != (Reaped{}) { // ...but the heartbeat renewed it
			t.Errorf("Reap after renewal = %+v, want nothing", r)
		}
		if _, err := s.Heartbeat(f.ctx, "w-unknown", nil, long); !errors.Is(err, ErrUnknownWorker) {
			t.Errorf("Heartbeat from an unregistered worker = %v, want ErrUnknownWorker", err)
		}
	})
}

func TestUnclaimedDispatchReturnsWithoutUsingAnAttempt(t *testing.T) {
	eachBackend(t, func(t *testing.T, s Store) {
		f := setup(t, s, "w1")
		tk := f.create("never claimed", 0)
		f.dispatch(tk.ID, "w1", none)

		if r := f.reap(long); r.Unclaimed != 1 {
			t.Fatalf("Reap = %+v, want 1 unclaimed", r)
		}
		got := f.get(tk.ID)
		if got.State != task.StatePending || got.WorkerID != "" || got.Attempts != 0 {
			t.Errorf("task = %+v; want PENDING, no worker, no attempt used", got)
		}
		if claimed, _ := s.Claim(f.ctx, "w1", 1, long); len(claimed) != 0 {
			t.Errorf("w1 claimed %v after the dispatch was taken back", ids(claimed))
		}
	})
}

func TestExpiredAttemptsRetryThenDeadLetter(t *testing.T) {
	eachBackend(t, func(t *testing.T, s Store) {
		f := setup(t, s, "w1")
		tk := f.create("keeps dying", 2)

		f.run(tk.ID, "w1", none)
		if r := f.reap(long); r.Retried != 1 || r.DeadLettered != 0 {
			t.Fatalf("first Reap = %+v, want 1 retried", r)
		}
		if got := f.get(tk.ID); got.State != task.StatePending || got.Attempts != 1 || got.LastError == "" {
			t.Errorf("after attempt 1: %+v", got)
		}

		f.run(tk.ID, "w1", none)
		if r := f.reap(long); r.Retried != 0 || r.DeadLettered != 1 {
			t.Fatalf("second Reap = %+v, want 1 dead-lettered", r)
		}
		got := f.get(tk.ID)
		if got.State != task.StateFailed || got.Attempts != 2 || got.Error == "" || got.WorkerID != "w1" {
			t.Errorf("after attempt 2: %+v; want FAILED with an error and its last worker", got)
		}
	})
}

func TestFailRetriesWithBackoffThenDeadLetters(t *testing.T) {
	eachBackend(t, func(t *testing.T, s Store) {
		f := setup(t, s, "w1")
		tk := f.create("flaky", 2)

		h := f.run(tk.ID, "w1", long)
		before := time.Now()
		state, err := s.Fail(f.ctx, "w1", h, "boom", Retry{Base: long, Cap: long})
		if err != nil || state != task.StatePending {
			t.Fatalf("Fail with attempts left = %s, %v; want PENDING", state, err)
		}
		got := f.get(tk.ID)
		if got.LastError != "boom" || got.Error != "" || got.RetryAt.Before(before.Add(-time.Second)) {
			t.Errorf("after a retryable failure: %+v", got)
		}

		// With a long backoff the retry is very likely not yet due. Draw it
		// again with none so the test is deterministic either way.
		if got.RetryAt.After(time.Now().Add(time.Second)) {
			if ready, _ := s.Dispatchable(f.ctx, 10, false); len(ready) != 0 {
				t.Errorf("a task inside its backoff was dispatchable: %v", ids(ready))
			}
		}
		forceDue(t, s, tk.ID)

		h = f.run(tk.ID, "w1", long)
		state, err = s.Fail(f.ctx, "w1", h, "boom again", noBackoff)
		if err != nil || state != task.StateFailed {
			t.Fatalf("Fail on the last attempt = %s, %v; want FAILED", state, err)
		}
		got = f.get(tk.ID)
		if got.Error != "boom again" || got.Attempts != 2 || !got.RetryAt.IsZero() {
			t.Errorf("dead letter = %+v", got)
		}

		// A client can send a dead letter back for another round.
		if _, err := s.Retry(f.ctx, f.create("not failed", 0).ID); !errors.Is(err, ErrNotRetryable) {
			t.Errorf("Retry of a PENDING task = %v, want ErrNotRetryable", err)
		}
		again, err := s.Retry(f.ctx, tk.ID)
		if err != nil || again.State != task.StatePending || again.Attempts != 0 || again.Error != "" {
			t.Errorf("Retry = %+v, %v; want PENDING with attempts reset", again, err)
		}
		if again.Fence != 2 {
			t.Errorf("Retry must not lower the fence: got %d, want 2", again.Fence)
		}
	})
}

func TestSilentWorkerIsMarkedDeadAndItsDispatchesReturned(t *testing.T) {
	eachBackend(t, func(t *testing.T, s Store) {
		f := setup(t, s, "w1")
		queued := f.create("queued", 0)
		running := f.create("running", 0)
		h := f.run(running.ID, "w1", long)
		f.dispatch(queued.ID, "w1", long)

		r := f.reap(none) // every heartbeat is now too old
		if r.WorkersLost != 1 || r.Unclaimed != 1 || r.Retried != 0 {
			t.Fatalf("Reap = %+v; want 1 worker lost and its unclaimed dispatch returned", r)
		}
		if got := f.get(running.ID); got.State != task.StateRunning {
			t.Errorf("a running attempt is governed by its lease, not by suspicion: got %s", got.State)
		}
		if n, _ := s.Dispatch(f.ctx, f.term, []Assignment{{queued.ID, "w1"}}, long); n != 0 {
			t.Error("dispatched to a DEAD worker")
		}

		// The worker was only slow. Its next heartbeat brings it back.
		if lost, err := s.Heartbeat(f.ctx, "w1", []Held{h}, long); err != nil || len(lost) != 0 {
			t.Fatalf("Heartbeat = %v, %v", lost, err)
		}
		if ws, _ := s.Workers(f.ctx); ws[0].State != WorkerAlive {
			t.Errorf("worker state after heartbeat = %s, want ALIVE", ws[0].State)
		}
	})
}

func TestLeaveReleasesEverythingWithoutCharging(t *testing.T) {
	eachBackend(t, func(t *testing.T, s Store) {
		f := setup(t, s, "w1")
		queued := f.create("queued", 0)
		running := f.create("running", 0)
		h := f.run(running.ID, "w1", long)
		f.dispatch(queued.ID, "w1", long)

		n, err := s.Leave(f.ctx, "w1")
		if err != nil || n != 2 {
			t.Fatalf("Leave = %d, %v; want 2 released", n, err)
		}
		for _, id := range []string{queued.ID, running.ID} {
			if got := f.get(id); got.State != task.StatePending || got.Attempts != 0 {
				t.Errorf("%s = %s with %d attempts; want PENDING, uncharged", id, got.State, got.Attempts)
			}
		}
		if err := s.Complete(f.ctx, "w1", h, "late"); !errors.Is(err, ErrLeaseLost) {
			t.Errorf("Complete after Leave = %v, want ErrLeaseLost", err)
		}
	})
}

// --- concurrency ---

func TestConcurrentCreatesGetDistinctIDs(t *testing.T) {
	eachBackend(t, func(t *testing.T, s Store) {
		const n = 60
		var wg sync.WaitGroup
		for range n {
			wg.Go(func() {
				if _, err := s.Create(context.Background(), NewTask{Name: "concurrent"}); err != nil {
					t.Errorf("create: %v", err)
				}
			})
		}
		wg.Wait()
		all, err := s.List(context.Background(), ListOptions{})
		if err != nil || len(all) != n {
			t.Errorf("List has %d tasks, %v; want %d", len(all), err, n)
		}
	})
}

func TestRacingCoordinatorsElectOneLeader(t *testing.T) {
	eachBackend(t, func(t *testing.T, s Store) {
		const n = 8
		var won atomic.Int32
		var wg sync.WaitGroup
		for i := range n {
			wg.Go(func() {
				_, err := s.Lead(context.Background(), string(rune('a'+i)), long)
				switch {
				case err == nil:
					won.Add(1)
				case !errors.Is(err, ErrNotLeader):
					t.Errorf("Lead: %v", err)
				}
			})
		}
		wg.Wait()
		if won.Load() != 1 {
			t.Errorf("%d coordinators won the same election, want 1", won.Load())
		}
	})
}

func TestRacingOutcomesRecordExactlyOne(t *testing.T) {
	eachBackend(t, func(t *testing.T, s Store) {
		f := setup(t, s, "w1")
		tk := f.create("raced", 0)
		h := f.run(tk.ID, "w1", long)

		var ok atomic.Int32
		var wg sync.WaitGroup
		for i := range 8 {
			wg.Go(func() {
				var err error
				if i%2 == 0 {
					err = s.Complete(f.ctx, "w1", h, "done")
				} else {
					_, err = s.Fail(f.ctx, "w1", h, "boom", noBackoff)
				}
				switch {
				case err == nil:
					ok.Add(1)
				case !errors.Is(err, ErrLeaseLost):
					t.Errorf("outcome: %v", err)
				}
			})
		}
		wg.Wait()
		if ok.Load() != 1 {
			t.Errorf("%d outcomes were recorded for one attempt, want 1", ok.Load())
		}
		events, _ := s.Events(f.ctx, tk.ID)
		if len(events) != 4 {
			t.Errorf("ledger has %d events, want 4 (submit, dispatch, claim, one outcome)", len(events))
		}
	})
}

// --- helpers ---

func ids(ts []task.Task) []string {
	out := make([]string, len(ts))
	for i, t := range ts {
		out[i] = t.ID
	}
	return out
}

// forceDue makes a backed-off task dispatchable now, by reaching into the
// implementation: the protocol itself offers no way to skip a backoff.
func forceDue(t *testing.T, s Store, id string) {
	t.Helper()
	switch s := s.(type) {
	case *Memory:
		s.mu.Lock()
		s.tasks[id].RetryAt = s.now()
		s.mu.Unlock()
	case *Postgres:
		if _, err := s.pool.Exec(context.Background(), `UPDATE tasks SET retry_at = now() WHERE id = $1`, id); err != nil {
			t.Fatal(err)
		}
	default:
		t.Fatalf("forceDue: unknown store %T", s)
	}
}

// --- wake-ups ---

func TestWakeUpsReachTheRightSubscriber(t *testing.T) {
	eachBackend(t, func(t *testing.T, s Store) {
		w, ok := s.(Waker)
		if !ok {
			t.Skip("this store does not push wake-ups")
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		changed := w.WakeOnChange(ctx)
		mine := w.WakeOnDispatch(ctx, "w1")
		theirs := w.WakeOnDispatch(ctx, "w2")

		f := setup(t, s, "w1", "w2")
		// A listener that has just connected wakes everyone once, in case
		// it missed something. Let that, and the registrations, pass.
		time.Sleep(300 * time.Millisecond)
		for _, ch := range []<-chan struct{}{changed, mine, theirs} {
			select {
			case <-ch:
			default:
			}
		}

		awaitWake := func(what string, ch <-chan struct{}) {
			t.Helper()
			select {
			case <-ch:
			case <-time.After(2 * time.Second):
				t.Fatalf("no wake-up for %s", what)
			}
		}
		tk := f.create("wakes the leader", 0)
		awaitWake("a submitted task", changed)
		f.dispatch(tk.ID, "w1", long)
		awaitWake("a dispatch to w1", mine)
		select {
		case <-theirs:
			t.Error("w2 was woken for a dispatch to w1")
		case <-time.After(100 * time.Millisecond):
		}
	})
}
