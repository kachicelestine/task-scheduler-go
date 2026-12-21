// Package worker runs the pool of workers and the dispatch loop that feeds it.
//
// Phase 1 keeps the workers inside the coordinator process: each one is a
// goroutine reading task IDs from its own buffered channel. That channel is
// the seam where Phase 2 drops in Valkey Streams -- the worker loop itself
// does not care where the task ID came from.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/kachicelestine/task-scheduler-go/internal/scheduler"
	"github.com/kachicelestine/task-scheduler-go/internal/store"
	"github.com/kachicelestine/task-scheduler-go/internal/task"
)

const (
	// workerCapacity is how many tasks one worker may hold at once: one it is
	// executing plus one queued behind it. Capping this is what keeps the
	// backlog in the coordinator instead of pre-committing it to workers --
	// which is what lets the priority algorithm reorder that backlog, and lets
	// the least-loaded algorithm see a load worth balancing.
	workerCapacity = 2

	dispatchTick  = 25 * time.Millisecond // how often the dispatcher looks for work
	heartbeatTick = 5 * time.Second       // how often workers stamp the registry
)

// Status is the dashboard's view of one worker.
type Status struct {
	ID       string `json:"id"`
	Load     int    `json:"load"`              // non-terminal tasks assigned to it
	Capacity int    `json:"capacity"`          // most it may hold at once
	Busy     bool   `json:"busy"`              // currently executing something
	Current  string `json:"current,omitempty"` // ID of the task it is executing
	Done     int    `json:"completed"`         // tasks finished since start-up
}

type node struct {
	id    string
	inbox chan string

	mu      sync.Mutex
	current string
	done    int
}

// Pool owns the workers, the dispatch loop, and the active algorithm.
type Pool struct {
	store store.Store
	nodes []*node

	mu    sync.RWMutex
	sched scheduler.Scheduler

	stop chan struct{}
	wg   sync.WaitGroup
	rnd  *rand.Rand
	rmu  sync.Mutex
}

// NewPool creates n hardcoded workers (worker-1 .. worker-n) driven by sched.
func NewPool(st store.Store, sched scheduler.Scheduler, n int) *Pool {
	if n < 1 {
		n = 1
	}
	p := &Pool{
		store: st,
		sched: sched,
		stop:  make(chan struct{}),
		rnd:   rand.New(rand.NewSource(time.Now().UnixNano())),
	}
	for i := 1; i <= n; i++ {
		p.nodes = append(p.nodes, &node{
			id:    fmt.Sprintf("worker-%d", i),
			inbox: make(chan string, workerCapacity),
		})
	}
	return p
}

// Start registers the workers, then launches the dispatch loop, the heartbeat
// loop and every worker goroutine.
func (p *Pool) Start(ctx context.Context) error {
	for _, n := range p.nodes {
		if err := p.store.RegisterWorker(ctx, n.id, workerCapacity); err != nil {
			return fmt.Errorf("register %s: %w", n.id, err)
		}
	}

	p.wg.Add(2)
	go p.dispatchLoop()
	go p.heartbeatLoop()
	for _, n := range p.nodes {
		p.wg.Add(1)
		go p.runWorker(n)
	}
	return nil
}

// Stop shuts the pool down and waits for the goroutines to exit.
func (p *Pool) Stop() {
	close(p.stop)
	p.wg.Wait()
}

// Algorithm reports the scheduling algorithm currently in use.
func (p *Pool) Algorithm() string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.sched.Name()
}

// SetAlgorithm swaps the scheduling algorithm while the pool is running.
func (p *Pool) SetAlgorithm(name string) error {
	s, err := scheduler.New(name)
	if err != nil {
		return err
	}
	p.mu.Lock()
	p.sched = s
	p.mu.Unlock()
	return nil
}

// Workers reports the state of every worker, ordered by ID.
func (p *Pool) Workers(ctx context.Context) ([]Status, error) {
	load, err := p.store.LoadByWorker(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]Status, 0, len(p.nodes))
	for _, n := range p.nodes {
		n.mu.Lock()
		cur, done := n.current, n.done
		n.mu.Unlock()
		out = append(out, Status{
			ID:       n.id,
			Load:     load[n.id],
			Capacity: workerCapacity,
			Busy:     cur != "",
			Current:  cur,
			Done:     done,
		})
	}
	return out, nil
}

// heartbeatLoop keeps each worker's registry entry fresh. Phase 1 only writes
// the stamp; Phase 3 is where a stale stamp starts meaning "this worker died,
// re-queue its work".
func (p *Pool) heartbeatLoop() {
	defer p.wg.Done()
	ticker := time.NewTicker(heartbeatTick)
	defer ticker.Stop()

	for {
		select {
		case <-p.stop:
			return
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(context.Background(), heartbeatTick)
			for _, n := range p.nodes {
				if err := p.store.Heartbeat(ctx, n.id); err != nil {
					log.Printf("heartbeat %s: %v", n.id, err)
					break
				}
			}
			cancel()
		}
	}
}

// dispatchLoop repeatedly asks the scheduler for a decision and acts on it.
func (p *Pool) dispatchLoop() {
	defer p.wg.Done()
	ticker := time.NewTicker(dispatchTick)
	defer ticker.Stop()

	for {
		select {
		case <-p.stop:
			return
		case <-ticker.C:
			// Drain as much of the pending queue as the workers will take.
			for {
				dispatched, err := p.dispatchOne(context.Background())
				if err != nil {
					// A store that is briefly unreachable must not kill the
					// scheduler: log it and try again on the next tick.
					log.Printf("dispatch: %v", err)
					break
				}
				if !dispatched {
					break
				}
			}
		}
	}
}

// dispatchOne assigns at most one task. It reports whether it assigned one.
func (p *Pool) dispatchOne(ctx context.Context) (bool, error) {
	pending, err := p.store.Pending(ctx)
	if err != nil {
		return false, fmt.Errorf("read pending: %w", err)
	}
	if len(pending) == 0 {
		return false, nil
	}

	loads, err := p.store.LoadByWorker(ctx)
	if err != nil {
		return false, fmt.Errorf("read worker load: %w", err)
	}

	p.mu.RLock()
	sched := p.sched
	p.mu.RUnlock()

	decision, ok := sched.Select(pending, p.snapshot(loads))
	if !ok {
		return false, nil
	}

	n := p.node(decision.WorkerID)
	if n == nil {
		return false, nil
	}
	// Guard: the algorithms already refuse to overfill a worker, but the
	// pool does not take that on trust.
	if loads[n.id] >= workerCapacity {
		return false, nil
	}

	// Claim the task before handing it over, so a second dispatch pass can
	// never see it as PENDING and assign it twice. Recording the algorithm
	// here is what makes the three of them comparable afterwards.
	algorithm := sched.Name()
	if _, err := p.store.Update(ctx, decision.TaskID, func(t *task.Task) {
		t.State = task.StateDispatched
		t.WorkerID = n.id
		t.Algorithm = algorithm
	}); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return false, nil // deleted between Pending() and now
		}
		return false, fmt.Errorf("claim %s: %w", decision.TaskID, err)
	}

	select {
	case n.inbox <- decision.TaskID:
		return true, nil
	default:
		// Worker queue is full: put the task back so another pass retries it.
		if _, err := p.store.Update(ctx, decision.TaskID, func(t *task.Task) {
			t.State = task.StatePending
			t.WorkerID = ""
		}); err != nil && !errors.Is(err, store.ErrNotFound) {
			return false, fmt.Errorf("release %s: %w", decision.TaskID, err)
		}
		return false, nil
	}
}

// snapshot builds the scheduler's view of the workers, ordered by ID.
func (p *Pool) snapshot(load map[string]int) []scheduler.Worker {
	ws := make([]scheduler.Worker, 0, len(p.nodes))
	for _, n := range p.nodes {
		ws = append(ws, scheduler.Worker{ID: n.id, Load: load[n.id], Capacity: workerCapacity})
	}
	sort.Slice(ws, func(i, j int) bool { return ws[i].ID < ws[j].ID })
	return ws
}

func (p *Pool) node(id string) *node {
	for _, n := range p.nodes {
		if n.id == id {
			return n
		}
	}
	return nil
}

// runWorker is one worker: take a task ID, run it, record the outcome.
func (p *Pool) runWorker(n *node) {
	defer p.wg.Done()
	for {
		select {
		case <-p.stop:
			return
		case id := <-n.inbox:
			p.execute(n, id)
		}
	}
}

func (p *Pool) execute(n *node, id string) {
	ctx := context.Background()

	t, err := p.store.Update(ctx, id, func(t *task.Task) { t.State = task.StateRunning })
	if err != nil {
		if !errors.Is(err, store.ErrNotFound) { // deleted while queued: not an error
			log.Printf("start %s: %v", id, err)
		}
		return
	}

	n.mu.Lock()
	n.current = id
	n.mu.Unlock()

	result, runErr := p.do(t)

	n.mu.Lock()
	n.current = ""
	n.done++
	n.mu.Unlock()

	if _, err := p.store.Update(ctx, id, func(t *task.Task) {
		if runErr != nil {
			t.State = task.StateFailed
			t.Error = runErr.Error()
			return
		}
		t.State = task.StateCompleted
		t.Result = result
	}); err != nil && !errors.Is(err, store.ErrNotFound) {
		log.Printf("finish %s: %v", id, err)
	}
}

// do is the stand-in for real work: it takes a variable amount of time, and
// fails on purpose when the payload starts with "fail" so the FAILED branch
// of the lifecycle is demonstrable.
func (p *Pool) do(t task.Task) (string, error) {
	p.rmu.Lock()
	d := time.Duration(400+p.rnd.Intn(1200)) * time.Millisecond
	p.rmu.Unlock()

	select {
	case <-p.stop:
		return "", errors.New("coordinator shutting down")
	case <-time.After(d):
	}

	if strings.HasPrefix(strings.ToLower(t.Payload), "fail") {
		return "", fmt.Errorf("payload rejected by %s", t.ID)
	}
	return fmt.Sprintf("processed %d bytes in %s", len(t.Payload), d.Round(time.Millisecond)), nil
}
