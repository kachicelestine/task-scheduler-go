package coordinator

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kachicelestine/task-scheduler-go/internal/store"
	"github.com/kachicelestine/task-scheduler-go/internal/task"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// partitioned cuts one coordinator off from leadership renewal while its
// other calls still get through, the shape of a partial partition or a long
// pause in the renewal path.
type partitioned struct {
	store.Store
	cut atomic.Bool
}

func (p *partitioned) Lead(ctx context.Context, id string, ttl time.Duration) (store.Term, error) {
	if p.cut.Load() {
		return store.Term{}, errors.New("i/o timeout")
	}
	return p.Store.Lead(ctx, id, ttl)
}

func fastConfig(id string) Config {
	return Config{ID: id, LeaseTTL: 150 * time.Millisecond, Tick: 2 * time.Millisecond,
		ReapEvery: 5 * time.Millisecond, ClaimTTL: time.Hour, DeadAfter: time.Hour, Logger: quiet}
}

func start(t *testing.T, st store.Store, cfg Config) (*Coordinator, context.CancelFunc) {
	t.Helper()
	c := New(st, cfg)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { c.Run(ctx); close(done) }()
	stop := func() { cancel(); <-done }
	t.Cleanup(stop)
	return c, stop
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func leader(cs ...*Coordinator) *Coordinator {
	var found *Coordinator
	for _, c := range cs {
		if c.Status().Role == "leader" {
			if found != nil {
				return nil // two at once
			}
			found = c
		}
	}
	return found
}

func TestOneLeaderAndFailover(t *testing.T) {
	st := store.NewMemory()
	a, stopA := start(t, st, fastConfig("a"))
	b, stopB := start(t, st, fastConfig("b"))

	eventually(t, "exactly one leads", func() bool { return leader(a, b) != nil })
	first, next, stopFirst := a, b, stopA
	if leader(a, b) == b {
		first, next, stopFirst = b, a, stopB
	}
	epoch := first.Status().Epoch

	// A clean shutdown resigns, so the other takes over at its next
	// campaign rather than after the lease runs out.
	stopFirst()
	eventually(t, "the other leads", func() bool { return leader(next) == next })
	if got := next.Status().Epoch; got != epoch+1 {
		t.Errorf("new leader at epoch %d, want %d", got, epoch+1)
	}
	c, _ := st.Cluster(context.Background(), time.Hour)
	if c.Leader.Holder != next.cfg.ID || len(c.Coordinators) != 2 {
		t.Errorf("Cluster = %+v", c)
	}
}

func TestLeaderDispatchesWithinCapacity(t *testing.T) {
	st := store.NewMemory()
	ctx := context.Background()
	for _, w := range []string{"w1", "w2"} {
		if err := st.RegisterWorker(ctx, w, 2); err != nil {
			t.Fatal(err)
		}
	}
	for range 7 {
		if _, err := st.Create(ctx, store.NewTask{Name: "t"}); err != nil {
			t.Fatal(err)
		}
	}
	c, _ := start(t, st, fastConfig("a"))

	eventually(t, "four tasks are dispatched", func() bool { return c.Status().Dispatched == 4 })
	time.Sleep(20 * time.Millisecond) // several more ticks: nothing more may fit
	ws, _ := st.Workers(ctx)
	for _, w := range ws {
		if w.Load != 2 {
			t.Errorf("%s load = %d, want its capacity, 2", w.ID, w.Load)
		}
	}
	if pending, _ := st.List(ctx, store.ListOptions{State: task.StatePending}); len(pending) != 3 {
		t.Errorf("%d tasks pending, want 3", len(pending))
	}
}

func TestLeaderReapsSilentWorkers(t *testing.T) {
	st := store.NewMemory()
	ctx := context.Background()
	if err := st.RegisterWorker(ctx, "w1", 2); err != nil {
		t.Fatal(err)
	}
	tk, _ := st.Create(ctx, store.NewTask{Name: "stranded"})

	cfg := fastConfig("a")
	cfg.DeadAfter = 50 * time.Millisecond // w1 never heartbeats
	c, _ := start(t, st, cfg)

	eventually(t, "w1 is marked DEAD", func() bool {
		ws, _ := st.Workers(ctx)
		return ws[0].State == store.WorkerDead
	})
	eventually(t, "the task it was given is back in the queue", func() bool {
		got, _ := st.Get(ctx, tk.ID)
		return got.State == task.StatePending && got.Fence == 1
	})
	if c.Status().Recovered != 1 {
		t.Errorf("recovered = %d, want 1", c.Status().Recovered)
	}
}

// TestCutOffLeaderIsFenced: a leader that cannot renew keeps acting only
// until its lease must have run out by its own clock, and whatever it tries
// after another coordinator takes over is refused by the store.
func TestCutOffLeaderIsFenced(t *testing.T) {
	mem := store.NewMemory()
	ctx := context.Background()
	if err := mem.RegisterWorker(ctx, "w1", 1000); err != nil {
		t.Fatal(err)
	}
	cut := &partitioned{Store: mem}
	a, _ := start(t, cut, fastConfig("a"))
	eventually(t, "a leads", func() bool { return a.Status().Role == "leader" })
	first := a.Status().Epoch

	cut.cut.Store(true)
	b, _ := start(t, mem, fastConfig("b"))
	eventually(t, "b takes over", func() bool { return b.Status().Role == "leader" })
	eventually(t, "a stands down", func() bool { return a.Status().Role == "follower" })

	// Every dispatch after b's term began carries b's epoch.
	for range 20 {
		if _, err := mem.Create(ctx, store.NewTask{Name: "t"}); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "the work is dispatched", func() bool {
		p, _ := mem.List(ctx, store.ListOptions{State: task.StatePending})
		return len(p) == 0
	})
	all, _ := mem.List(ctx, store.ListOptions{})
	for _, tk := range all {
		events, _ := mem.Events(ctx, tk.ID)
		for _, e := range events {
			if e.To == task.StateDispatched && e.Epoch == first {
				t.Errorf("%s was dispatched under a's stale epoch %d", tk.ID, first)
			}
		}
	}
}
