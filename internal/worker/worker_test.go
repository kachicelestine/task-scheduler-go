package worker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kachicelestine/task-scheduler-go/internal/store"
	"github.com/kachicelestine/task-scheduler-go/internal/task"
)

// These tests play the leader by hand, dispatching straight through the
// store, so each one controls exactly what the worker is given.

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// flakyStore can cut the worker off from the store. While down, every
// heartbeat and claim fails as if the database were unreachable.
type flakyStore struct {
	store.Store
	down atomic.Bool
}

var errUnreachable = errors.New("connection refused")

func (f *flakyStore) Heartbeat(ctx context.Context, id string, held []store.Held, ttl time.Duration) ([]store.Held, error) {
	if f.down.Load() {
		return nil, errUnreachable
	}
	return f.Store.Heartbeat(ctx, id, held, ttl)
}

func (f *flakyStore) Claim(ctx context.Context, id string, n int, ttl time.Duration) ([]task.Task, error) {
	if f.down.Load() {
		return nil, errUnreachable
	}
	return f.Store.Claim(ctx, id, n, ttl)
}

type rig struct {
	t    *testing.T
	st   *flakyStore
	term store.Term
	w    *Worker
	stop context.CancelFunc
	done chan error
}

func newRig(t *testing.T, cfg Config, h Handler) *rig {
	t.Helper()
	st := &flakyStore{Store: store.NewMemory()}
	term, err := st.Lead(context.Background(), "test-leader", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ID = "w1"
	cfg.Logger = quiet
	if cfg.Poll == 0 {
		cfg.Poll = 2 * time.Millisecond
	}
	if cfg.Heartbeat == 0 {
		cfg.Heartbeat = 10 * time.Millisecond
	}
	if cfg.Drain == 0 {
		cfg.Drain = time.Second
	}
	cfg.Retry = store.Retry{Base: time.Millisecond, Cap: time.Millisecond}

	r := &rig{t: t, st: st, term: term, w: New(st, cfg, h), done: make(chan error, 1)}
	ctx, cancel := context.WithCancel(context.Background())
	r.stop = cancel
	go func() { r.done <- r.w.Run(ctx) }()
	r.eventually("the worker registers", func() bool {
		ws, _ := st.Workers(context.Background())
		return len(ws) == 1
	})
	t.Cleanup(func() { r.shutdown() })
	return r
}

func (r *rig) shutdown() {
	if r.stop != nil {
		r.stop()
		r.stop = nil
		<-r.done
	}
}

// give submits a task and dispatches it to the worker.
func (r *rig) give(payload string, maxAttempts int) string {
	r.t.Helper()
	ctx := context.Background()
	tk, err := r.st.Create(ctx, store.NewTask{Name: "t", Payload: payload, MaxAttempts: maxAttempts})
	if err != nil {
		r.t.Fatal(err)
	}
	if n, err := r.st.Dispatch(ctx, r.term, []store.Assignment{{TaskID: tk.ID, WorkerID: "w1"}}, time.Hour); n != 1 || err != nil {
		r.t.Fatalf("dispatch: %d, %v", n, err)
	}
	return tk.ID
}

func (r *rig) get(id string) task.Task {
	r.t.Helper()
	tk, err := r.st.Get(context.Background(), id)
	if err != nil {
		r.t.Fatal(err)
	}
	return tk
}

func (r *rig) eventually(what string, ok func() bool) {
	r.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			r.t.Fatalf("timed out waiting until %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func (r *rig) state(id string, want task.State) {
	r.t.Helper()
	r.eventually(id+" is "+string(want), func() bool { return r.get(id).State == want })
}

func TestCompletesAndFails(t *testing.T) {
	r := newRig(t, Config{}, Simulate)
	ok := r.give("sleep:5", 0)
	bad := r.give("fail:5", 1)

	r.state(ok, task.StateCompleted)
	r.state(bad, task.StateFailed)
	if got := r.get(bad); got.Error != "payload rejected" {
		t.Errorf("error = %q", got.Error)
	}
	if s := r.w.Stats(); s.Completed != 1 || s.Failed != 1 || s.Abandoned != 0 {
		t.Errorf("stats = %+v", s)
	}
}

func TestRespectsCapacity(t *testing.T) {
	var running, peak atomic.Int32
	h := func(ctx context.Context, _ task.Task) (string, error) {
		n := running.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
		running.Add(-1)
		return "ok", nil
	}
	r := newRig(t, Config{Capacity: 2}, h)
	ids := []string{r.give("", 0), r.give("", 0), r.give("", 0), r.give("", 0), r.give("", 0)}
	for _, id := range ids {
		r.state(id, task.StateCompleted)
	}
	if peak.Load() != 2 {
		t.Errorf("peak concurrency = %d, want exactly the capacity, 2", peak.Load())
	}
}

func TestPanicFailsTheAttemptNotTheProcess(t *testing.T) {
	r := newRig(t, Config{}, func(context.Context, task.Task) (string, error) { panic("bad input") })
	id := r.give("", 1)
	r.state(id, task.StateFailed)
	if got := r.get(id); !strings.Contains(got.Error, "handler panicked: bad input") {
		t.Errorf("error = %q", got.Error)
	}
}

func TestAttemptTimeout(t *testing.T) {
	r := newRig(t, Config{AttemptTimeout: 20 * time.Millisecond}, Simulate)
	id := r.give("hang", 1)
	r.state(id, task.StateFailed)
	if got := r.get(id); !strings.Contains(got.Error, "timed out") {
		t.Errorf("error = %q", got.Error)
	}
}

// TestLostLeaseAbandonsTheAttempt: when a heartbeat learns that an attempt
// is no longer this worker's, the attempt is cancelled and its outcome is
// not recorded, even as a failure.
func TestLostLeaseAbandonsTheAttempt(t *testing.T) {
	r := newRig(t, Config{}, Simulate)
	id := r.give("hang", 0)
	r.state(id, task.StateRunning)
	if err := r.st.Delete(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	r.eventually("the attempt is abandoned", func() bool {
		s := r.w.Stats()
		return s.Abandoned == 1 && s.Running == 0
	})
	if s := r.w.Stats(); s.Failed != 0 {
		t.Errorf("stats = %+v; an abandoned attempt is not a failed one", s)
	}
}

// TestFencesItselfWhenCutOff: a worker that cannot renew its leases for a
// whole lease period abandons its attempts, because by then the leader may
// have handed them to someone else; and takes work again once it is back.
func TestFencesItselfWhenCutOff(t *testing.T) {
	r := newRig(t, Config{LeaseTTL: 100 * time.Millisecond, Heartbeat: 10 * time.Millisecond}, Simulate)
	id := r.give("hang", 0)
	r.state(id, task.StateRunning)

	r.st.down.Store(true)
	cut := time.Now()
	r.eventually("the worker fences itself", func() bool { return r.w.Stats().Abandoned == 1 })
	if waited := time.Since(cut); waited < 80*time.Millisecond {
		t.Errorf("fenced after %s; it must wait out a lease (100ms) first", waited)
	}

	r.st.down.Store(false)
	next := r.give("sleep:1", 0)
	r.state(next, task.StateCompleted)
}

// TestDrainFinishesRunningWork: shutdown lets running attempts finish.
func TestDrainFinishesRunningWork(t *testing.T) {
	r := newRig(t, Config{Drain: 2 * time.Second}, Simulate)
	id := r.give("sleep:100", 0)
	r.state(id, task.StateRunning)
	r.shutdown()
	if got := r.get(id); got.State != task.StateCompleted {
		t.Errorf("after a drain: %s, want COMPLETED", got.State)
	}
}

// TestDrainDeadlineHandsWorkBack: what cannot finish in time goes back to
// the queue without using up an attempt, along with what was never claimed.
func TestDrainDeadlineHandsWorkBack(t *testing.T) {
	r := newRig(t, Config{Drain: 30 * time.Millisecond, Capacity: 1}, Simulate)
	stuck := r.give("hang", 0)
	r.state(stuck, task.StateRunning)
	queued := r.give("sleep:1", 0) // capacity 1: never claimed

	r.shutdown()
	for _, id := range []string{stuck, queued} {
		if got := r.get(id); got.State != task.StatePending || got.Attempts != 0 {
			t.Errorf("%s = %s after %d attempts; want PENDING, uncharged", id, got.State, got.Attempts)
		}
	}
	ws, _ := r.st.Workers(context.Background())
	if ws[0].State != store.WorkerLeft {
		t.Errorf("worker state = %s, want LEFT", ws[0].State)
	}
}

func TestSimulatePayloads(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		payload  string
		attempts int
		wantErr  bool
	}{
		{"sleep:0", 1, false},
		{"flaky:2:0", 1, true},
		{"flaky:2:0", 2, true},
		{"flaky:2:0", 3, false},
		{"fail:0", 5, true},
		{"FAIL here:0", 1, true},
	} {
		_, err := Simulate(ctx, task.Task{Payload: c.payload, Attempts: c.attempts})
		if (err != nil) != c.wantErr {
			t.Errorf("Simulate(%q, attempt %d) error = %v, want error: %v", c.payload, c.attempts, err, c.wantErr)
		}
	}

	hung, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
	defer cancel()
	if _, err := Simulate(hung, task.Task{Payload: "hang"}); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("hang returned %v, want the context's error", err)
	}
}
