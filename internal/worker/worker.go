// Package worker executes tasks. A worker claims what the leader dispatched
// to it, runs each attempt under a lease it keeps renewing, and records the
// outcome against the fence it was given.
//
// A worker shares nothing with a coordinator but the store, so it can run
// in a process of its own (cmd/worker) or inside a coordinator (-workers N).
// Either way it holds three promises:
//
//   - It renews the lease on every attempt it is running, once per Heartbeat.
//     If the store says an attempt is no longer its own, it abandons it.
//   - If it cannot renew for LeaseTTL, it assumes its leases have run out and
//     abandons everything: by then the leader may have handed the work on,
//     and running it twice is worse than running it late.
//   - On shutdown it stops claiming, gives running attempts until Drain to
//     finish, and hands back whatever is left without charging an attempt.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kachicelestine/task-scheduler-go/internal/store"
	"github.com/kachicelestine/task-scheduler-go/internal/task"
)

// Handler does the work of one attempt. It must return when ctx is done;
// an attempt that ignores its context keeps its slot until it returns.
type Handler func(ctx context.Context, t task.Task) (result string, err error)

// Config tunes a worker. Zero values take the defaults below.
type Config struct {
	ID             string
	Capacity       int           // attempts run at once
	Poll           time.Duration // how often to look for new work while there is room
	Heartbeat      time.Duration // how often to renew leases
	LeaseTTL       time.Duration // how long each renewal lasts; several heartbeats
	AttemptTimeout time.Duration // the longest one attempt may run
	Drain          time.Duration // how long shutdown waits for running attempts
	Retry          store.Retry   // backoff after a failed attempt
	Logger         *slog.Logger
}

// Defaults.
const (
	DefaultCapacity       = 2
	DefaultPoll           = 25 * time.Millisecond
	DefaultHeartbeat      = time.Second
	DefaultLeaseTTL       = 5 * time.Second
	DefaultAttemptTimeout = 30 * time.Second
	DefaultDrain          = 10 * time.Second
)

// DefaultRetry is the backoff after a failed attempt.
var DefaultRetry = store.Retry{Base: 500 * time.Millisecond, Cap: 30 * time.Second}

func (c Config) withDefaults() Config {
	if c.Capacity <= 0 {
		c.Capacity = DefaultCapacity
	}
	if c.Poll <= 0 {
		c.Poll = DefaultPoll
	}
	if c.Heartbeat <= 0 {
		c.Heartbeat = DefaultHeartbeat
	}
	if c.LeaseTTL <= 0 {
		c.LeaseTTL = DefaultLeaseTTL
	}
	if c.AttemptTimeout <= 0 {
		c.AttemptTimeout = DefaultAttemptTimeout
	}
	if c.Drain <= 0 {
		c.Drain = DefaultDrain
	}
	if c.Retry == (store.Retry{}) {
		c.Retry = DefaultRetry
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return c
}

// Why an attempt's context was cancelled. The first three mean the outcome
// is no longer this worker's to record.
var (
	errLeaseLost = errors.New("lease lost")
	errFenced    = errors.New("could not renew leases; abandoning attempts")
	errShutdown  = errors.New("worker shutting down")
	errTimedOut  = errors.New("attempt timed out")
)

// Worker runs attempts. Create one with New and start it with Run.
type Worker struct {
	st     store.Store
	cfg    Config
	handle Handler
	log    *slog.Logger

	mu      sync.Mutex
	running map[string]*attempt
	wake    chan struct{}
	fenced  atomic.Bool // leases presumed lost: claim nothing until a heartbeat gets through

	completed, failed, abandoned atomic.Int64
}

type attempt struct {
	held   store.Held
	cancel context.CancelCauseFunc
}

// Stats counts what this worker process has done since it started.
type Stats struct {
	ID        string `json:"id"`
	Running   int    `json:"running"`
	Completed int64  `json:"completed"`
	Failed    int64  `json:"failed"`    // attempts that returned an error
	Abandoned int64  `json:"abandoned"` // attempts given up: lease lost, fenced, or shut down
}

// New returns a worker that runs h. It does nothing until Run.
func New(st store.Store, cfg Config, h Handler) *Worker {
	cfg = cfg.withDefaults()
	return &Worker{
		st:      st,
		cfg:     cfg,
		handle:  h,
		log:     cfg.Logger.With("worker", cfg.ID),
		running: make(map[string]*attempt),
		wake:    make(chan struct{}, 1),
	}
}

// Stats reports this worker's counters.
func (w *Worker) Stats() Stats {
	w.mu.Lock()
	n := len(w.running)
	w.mu.Unlock()
	return Stats{ID: w.cfg.ID, Running: n, Completed: w.completed.Load(),
		Failed: w.failed.Load(), Abandoned: w.abandoned.Load()}
}

// Run registers the worker and executes attempts until ctx is done, then
// drains and leaves. It returns an error only if it could never register.
func (w *Worker) Run(ctx context.Context) error {
	if err := w.register(ctx); err != nil {
		return err
	}
	w.log.Info("worker started", "capacity", w.cfg.Capacity, "lease", w.cfg.LeaseTTL)

	// The heartbeat outlives ctx: running attempts keep their leases
	// through the drain.
	hbCtx, stopHB := context.WithCancel(context.Background())
	hbDone := make(chan struct{})
	go func() { defer close(hbDone); w.heartbeat(hbCtx) }()

	// A store that can push wake-ups tells us the moment the leader
	// dispatches to us; the poll stays as the backstop.
	var dispatched <-chan struct{}
	if wk, ok := w.st.(store.Waker); ok {
		dispatched = wk.WakeOnDispatch(ctx, w.cfg.ID)
	}

	var attempts sync.WaitGroup
	poll := time.NewTicker(w.cfg.Poll)
	defer poll.Stop()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			continue
		case <-poll.C:
		case <-w.wake:
		case <-dispatched:
		}
		if w.fenced.Load() {
			continue
		}
		free := w.cfg.Capacity - w.Stats().Running
		if free <= 0 {
			continue
		}
		claimed, err := w.st.Claim(ctx, w.cfg.ID, free, w.cfg.LeaseTTL)
		if err != nil {
			if ctx.Err() == nil {
				w.log.Warn("claim failed", "err", err)
			}
			continue
		}
		for _, t := range claimed {
			w.start(&attempts, t)
		}
	}

	w.log.Info("draining", "running", w.Stats().Running, "deadline", w.cfg.Drain)
	if !waitFor(&attempts, w.cfg.Drain) {
		w.abandonAll(errShutdown)
		waitFor(&attempts, time.Second) // a handler that ignores its context is left behind
	}
	stopHB()
	<-hbDone

	// Hand back anything still held: dispatches never claimed, and attempts
	// the drain deadline cut short. Neither is charged an attempt.
	leaveCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	n, err := w.st.Leave(leaveCtx, w.cfg.ID)
	if err != nil {
		w.log.Warn("leave failed; leases will expire instead", "err", err)
	}
	s := w.Stats()
	w.log.Info("worker stopped", "released", n, "completed", s.Completed, "failed", s.Failed, "abandoned", s.Abandoned)
	return nil
}

func (w *Worker) register(ctx context.Context) error {
	for {
		err := w.st.RegisterWorker(ctx, w.cfg.ID, w.cfg.Capacity)
		if err == nil {
			return nil
		}
		w.log.Warn("register failed; retrying", "err", err)
		select {
		case <-ctx.Done():
			return fmt.Errorf("register worker %s: %w", w.cfg.ID, err)
		case <-time.After(time.Second):
		}
	}
}

// start runs one attempt in its own goroutine. Its context is its own, not
// the worker's: an attempt is ended by its timeout, by losing its lease, or
// by the drain deadline, never just because shutdown has begun.
func (w *Worker) start(wg *sync.WaitGroup, t task.Task) {
	held := store.Held{TaskID: t.ID, Fence: t.Fence}
	actx, cancel := context.WithCancelCause(context.Background())
	tctx, stopTimer := context.WithTimeoutCause(actx, w.cfg.AttemptTimeout, errTimedOut)

	w.mu.Lock()
	w.running[t.ID] = &attempt{held: held, cancel: cancel}
	w.mu.Unlock()

	wg.Add(1)
	go func() {
		defer wg.Done()
		defer func() {
			stopTimer()
			cancel(nil)
			w.mu.Lock()
			delete(w.running, t.ID)
			w.mu.Unlock()
			select {
			case w.wake <- struct{}{}:
			default:
			}
		}()

		log := w.log.With("task", t.ID, "attempt", t.Attempts, "fence", t.Fence)
		result, err := w.safely(tctx, t)
		cause := context.Cause(tctx)

		// A result in hand is always worth offering: the fence decides
		// whether it still counts. A failure caused by our own cancellation
		// is not the task's fault, and is not recorded against it.
		if err != nil && (errors.Is(cause, errLeaseLost) || errors.Is(cause, errFenced) || errors.Is(cause, errShutdown)) {
			w.abandoned.Add(1)
			log.Warn("attempt abandoned", "reason", cause)
			return
		}

		rctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err == nil {
			err = w.st.Complete(rctx, w.cfg.ID, held, result)
			if err == nil {
				w.completed.Add(1)
				log.Debug("completed")
				return
			}
		} else {
			msg := err.Error()
			if errors.Is(cause, errTimedOut) {
				msg = fmt.Sprintf("attempt timed out after %s", w.cfg.AttemptTimeout)
			}
			w.failed.Add(1)
			var to task.State
			to, err = w.st.Fail(rctx, w.cfg.ID, held, msg, w.cfg.Retry)
			if err == nil {
				log.Info("attempt failed", "err", msg, "now", to)
				return
			}
		}
		if errors.Is(err, store.ErrLeaseLost) {
			w.abandoned.Add(1)
			log.Warn("outcome discarded: the lease was lost before it could be recorded")
			return
		}
		// The store is unreachable. The lease will run out and the leader
		// will retry the task; there is nothing better to do from here.
		log.Error("could not record outcome", "err", err)
	}()
}

// safely runs the handler, turning a panic into a failed attempt rather
// than a dead process.
func (w *Worker) safely(ctx context.Context, t task.Task) (result string, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("handler panicked: %v", r)
		}
	}()
	return w.handle(ctx, t)
}

// abandonAll cancels every running attempt with the given cause.
func (w *Worker) abandonAll(cause error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, a := range w.running {
		a.cancel(cause)
	}
}

// heartbeat renews leases until ctx is done, abandoning attempts the store
// says are no longer this worker's, and every attempt if renewal has failed
// for long enough that the leases must be presumed expired.
func (w *Worker) heartbeat(ctx context.Context) {
	tick := time.NewTicker(w.cfg.Heartbeat)
	defer tick.Stop()
	lastOK := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}

		w.mu.Lock()
		held := make([]store.Held, 0, len(w.running))
		for _, a := range w.running {
			held = append(held, a.held)
		}
		w.mu.Unlock()

		sent := time.Now()
		lost, err := w.st.Heartbeat(ctx, w.cfg.ID, held, w.cfg.LeaseTTL)
		switch {
		case errors.Is(err, store.ErrUnknownWorker):
			// Someone removed our registration. Register again; the leases
			// are checked on the next beat.
			w.log.Warn("registration missing; registering again")
			_ = w.st.RegisterWorker(ctx, w.cfg.ID, w.cfg.Capacity)
			continue
		case err != nil:
			// Every lease this worker holds was renewed at lastOK at the
			// latest, by a clock that cannot be behind ours, so none can
			// outlive lastOK + LeaseTTL. Past that, assume they are gone.
			if time.Since(lastOK) >= w.cfg.LeaseTTL && !w.fenced.Swap(true) {
				w.log.Error("cannot renew leases; abandoning running attempts", "err", err,
					"since", time.Since(lastOK).Round(time.Millisecond))
				w.abandonAll(errFenced)
			} else if ctx.Err() == nil {
				w.log.Warn("heartbeat failed", "err", err)
			}
			continue
		}
		lastOK = sent
		if w.fenced.Swap(false) {
			// Back in touch. What was abandoned stays abandoned (the leases
			// may well have gone to another worker), but new work is fine.
			w.log.Info("heartbeat restored; taking work again")
		}
		for _, h := range lost {
			w.mu.Lock()
			a, ok := w.running[h.TaskID]
			w.mu.Unlock()
			if ok && a.held == h {
				a.cancel(errLeaseLost)
			}
		}
	}
}

// waitFor waits for wg for at most d, reporting whether it finished.
func waitFor(wg *sync.WaitGroup, d time.Duration) bool {
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
		return true
	case <-time.After(d):
		return false
	}
}
