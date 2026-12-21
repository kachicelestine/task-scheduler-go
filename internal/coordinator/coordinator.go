// Package coordinator runs one coordinator process's control loop.
//
// Any number of coordinators may run against one store. All of them serve
// the API; one at a time, the leader, also schedules. Each coordinator
// campaigns for the leadership lease every LeaseTTL/3. The holder renews it
// on the same beat and, while it holds it, does two jobs:
//
//	dispatch  every Tick: read the dispatchable tasks and the live workers,
//	          let the scheduling algorithm plan a batch, apply it in one write
//	reap      every ReapEvery: mark silent workers DEAD, take back dispatches
//	          nobody claimed, and retry or dead-letter expired attempts
//
// Both writes carry the leader's term, and the store refuses them once the
// term is stale, so a coordinator that has lost the lease without noticing
// (a long pause, a partition) cannot schedule anything. Noticing is only an
// optimisation: a leader that fails to renew stops acting once its lease
// must have run out by its own clock, and a refused write makes it a
// follower at once.
package coordinator

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kachicelestine/task-scheduler-go/internal/scheduler"
	"github.com/kachicelestine/task-scheduler-go/internal/store"
)

// Config tunes a coordinator. Zero values take the defaults below.
type Config struct {
	ID        string
	Addr      string        // where this coordinator serves the API, as reported in /cluster
	LeaseTTL  time.Duration // leadership lease
	Tick      time.Duration // dispatch interval
	ReapEvery time.Duration // recovery interval
	ClaimTTL  time.Duration // how long a worker has to claim a dispatch
	DeadAfter time.Duration // heartbeat silence before a worker is marked DEAD
	Batch     int           // most tasks planned per tick
	Retry     store.Retry   // backoff after an attempt's lease runs out
	Logger    *slog.Logger
}

// Defaults.
const (
	DefaultLeaseTTL  = 3 * time.Second
	DefaultTick      = 25 * time.Millisecond
	DefaultReapEvery = 250 * time.Millisecond
	DefaultClaimTTL  = 2 * time.Second
	DefaultDeadAfter = 3 * time.Second
	DefaultBatch     = 512
)

// DefaultRetry is the backoff after an attempt's lease runs out.
var DefaultRetry = store.Retry{Base: 500 * time.Millisecond, Cap: 30 * time.Second}

func (c Config) withDefaults() Config {
	if c.LeaseTTL <= 0 {
		c.LeaseTTL = DefaultLeaseTTL
	}
	if c.Tick <= 0 {
		c.Tick = DefaultTick
	}
	if c.ReapEvery <= 0 {
		c.ReapEvery = DefaultReapEvery
	}
	if c.ClaimTTL <= 0 {
		c.ClaimTTL = DefaultClaimTTL
	}
	if c.DeadAfter <= 0 {
		c.DeadAfter = DefaultDeadAfter
	}
	if c.Batch <= 0 {
		c.Batch = DefaultBatch
	}
	if c.Retry == (store.Retry{}) {
		c.Retry = DefaultRetry
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return c
}

// Coordinator is one coordinator's control loop. Create it with New and
// start it with Run.
type Coordinator struct {
	st  store.Store
	cfg Config
	log *slog.Logger

	mu       sync.Mutex
	leading  bool
	term     store.Term
	deadline time.Time // by our own clock, when the lease must have run out
	sched    scheduler.Scheduler

	dispatched, recovered atomic.Int64
}

// Status is what this coordinator knows about its own role.
type Status struct {
	ID         string `json:"id"`
	Role       string `json:"role"`  // "leader" or "follower"
	Epoch      int64  `json:"epoch"` // the term it leads, when it leads
	Algorithm  string `json:"algorithm,omitempty"`
	Dispatched int64  `json:"dispatched"` // tasks this process dispatched while leading
	Recovered  int64  `json:"recovered"`  // dispatches and attempts this process took back
}

// New returns a coordinator. It does nothing until Run.
func New(st store.Store, cfg Config) *Coordinator {
	cfg = cfg.withDefaults()
	return &Coordinator{st: st, cfg: cfg, log: cfg.Logger.With("coordinator", cfg.ID)}
}

// Status reports this coordinator's role.
func (c *Coordinator) Status() Status {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := Status{ID: c.cfg.ID, Role: "follower",
		Dispatched: c.dispatched.Load(), Recovered: c.recovered.Load()}
	if c.leadingLocked() {
		s.Role, s.Epoch, s.Algorithm = "leader", c.term.Epoch, c.sched.Name()
	}
	return s
}

func (c *Coordinator) leadingLocked() bool {
	return c.leading && time.Now().Before(c.deadline)
}

// leadership returns the term to act under, if this coordinator should act.
func (c *Coordinator) leadership() (store.Term, scheduler.Scheduler, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.leadingLocked() {
		return store.Term{}, nil, false
	}
	return c.term, c.sched, true
}

// Run campaigns, and schedules while leading, until ctx is done. On the way
// out it resigns, so that a follower takes over at once rather than after
// the lease runs out.
func (c *Coordinator) Run(ctx context.Context) error {
	renew := time.NewTicker(c.cfg.LeaseTTL / 3)
	defer renew.Stop()
	tick := time.NewTicker(c.cfg.Tick)
	defer tick.Stop()
	reap := time.NewTicker(c.cfg.ReapEvery)
	defer reap.Stop()

	// A store that can push wake-ups lets the leader dispatch the moment a
	// task arrives or a slot frees, instead of at its next tick. The tick
	// stays as the backstop.
	var changed <-chan struct{}
	if w, ok := c.st.(store.Waker); ok {
		changed = w.WakeOnChange(ctx)
	}

	c.campaign(ctx)
	for {
		select {
		case <-ctx.Done():
			c.resign()
			return nil
		case <-renew.C:
			c.campaign(ctx)
		case <-tick.C:
			c.dispatch(ctx)
		case <-changed:
			c.dispatch(ctx)
		case <-reap.C:
			c.reap(ctx)
		}
	}
}

func (c *Coordinator) campaign(ctx context.Context) {
	if err := c.st.Announce(ctx, c.cfg.ID, c.cfg.Addr); err != nil && ctx.Err() == nil {
		c.log.Warn("announce failed", "err", err)
	}

	sent := time.Now()
	term, err := c.st.Lead(ctx, c.cfg.ID, c.cfg.LeaseTTL)
	if ctx.Err() != nil {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case err == nil:
		// The store computed the expiry from its own clock, at or after
		// `sent` by ours, so sent+TTL can only be early. Early is safe.
		c.deadline = sent.Add(c.cfg.LeaseTTL)
		if !c.leading || term.Epoch != c.term.Epoch {
			c.log.Info("leading", "epoch", term.Epoch, "algorithm", term.Algorithm)
			c.sched = nil // a new term starts a fresh rotation
		}
		if c.sched == nil || c.sched.Name() != term.Algorithm {
			s, err := scheduler.New(term.Algorithm)
			if err != nil {
				c.log.Error("unknown algorithm in the leader record; keeping the last", "algorithm", term.Algorithm)
				break
			}
			if c.sched != nil {
				c.log.Info("algorithm changed", "algorithm", term.Algorithm)
			}
			c.sched = s
		}
		c.leading, c.term = true, term
	case errors.Is(err, store.ErrNotLeader):
		if c.leading {
			c.log.Warn("lost leadership", "epoch", c.term.Epoch, "leader", term.Holder)
		}
		c.leading = false
	default:
		// The store is unreachable. Keep acting until the lease must have
		// run out (leadership() checks the deadline); the store will refuse
		// anything later anyway.
		c.log.Warn("lease renewal failed", "err", err, "leading", c.leadingLocked())
	}
}

// stepDown is called when the store refuses a write for a stale term.
func (c *Coordinator) stepDown(term store.Term) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.leading && c.term.Epoch == term.Epoch {
		c.log.Warn("fenced: the store refused a write under a stale term", "epoch", term.Epoch)
		c.leading = false
	}
}

func (c *Coordinator) dispatch(ctx context.Context) {
	term, sched, ok := c.leadership()
	if !ok {
		return
	}
	pending, err := c.st.Dispatchable(ctx, c.cfg.Batch, sched.Name() == scheduler.PriorityName)
	if err != nil || len(pending) == 0 {
		if err != nil && ctx.Err() == nil {
			c.log.Warn("read dispatchable tasks", "err", err)
		}
		return
	}
	ws, err := c.st.Workers(ctx)
	if err != nil {
		if ctx.Err() == nil {
			c.log.Warn("read workers", "err", err)
		}
		return
	}
	alive := make([]scheduler.Worker, 0, len(ws))
	for _, w := range ws {
		if w.State == store.WorkerAlive {
			alive = append(alive, scheduler.Worker{ID: w.ID, Load: w.Load, Capacity: w.Capacity})
		}
	}

	plan := scheduler.Plan(sched, pending, alive)
	if len(plan) == 0 {
		return
	}
	as := make([]store.Assignment, len(plan))
	for i, d := range plan {
		as[i] = store.Assignment{TaskID: d.TaskID, WorkerID: d.WorkerID}
	}
	n, err := c.st.Dispatch(ctx, term, as, c.cfg.ClaimTTL)
	switch {
	case errors.Is(err, store.ErrNotLeader):
		c.stepDown(term)
	case err != nil:
		if ctx.Err() == nil {
			c.log.Warn("dispatch", "err", err)
		}
	default:
		c.dispatched.Add(int64(n))
	}
}

func (c *Coordinator) reap(ctx context.Context) {
	term, _, ok := c.leadership()
	if !ok {
		return
	}
	r, err := c.st.Reap(ctx, term, c.cfg.DeadAfter, c.cfg.Retry)
	switch {
	case errors.Is(err, store.ErrNotLeader):
		c.stepDown(term)
		return
	case err != nil:
		if ctx.Err() == nil {
			c.log.Warn("reap", "err", err)
		}
		return
	}
	if r != (store.Reaped{}) {
		c.recovered.Add(int64(r.Unclaimed + r.Retried + r.DeadLettered))
		c.log.Info("recovered", "workers_lost", r.WorkersLost, "unclaimed", r.Unclaimed,
			"retried", r.Retried, "dead_lettered", r.DeadLettered)
	}
}

func (c *Coordinator) resign() {
	c.mu.Lock()
	leading := c.leading
	c.leading = false
	c.mu.Unlock()
	if !leading {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := c.st.Resign(ctx, c.cfg.ID); err != nil {
		c.log.Warn("resign failed; followers will wait out the lease", "err", err)
		return
	}
	c.log.Info("resigned leadership")
}
