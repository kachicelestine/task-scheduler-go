// Package scheduler decides which pending task runs next, and on which worker.
//
// A scheduling decision has two halves: pick a task from the pending queue,
// then pick a worker to run it on. The three required algorithms differ in
// which half they take a position on, so each one makes the whole decision:
//
//	round-robin   next task in submission order  -> workers taken in strict
//	                                                rotation
//	priority      highest-priority task first    -> workers taken in strict
//	                                                rotation
//	least-loaded  next task in submission order  -> worker with the fewest
//	                                                non-terminal tasks
//
// No algorithm hands work to a worker that is already at capacity; it waits
// instead. That is what keeps the backlog in the coordinator, where priority
// can still reorder it, rather than frozen in a worker queue.
//
// Every algorithm is deterministic, which is what makes the tests in
// scheduler_test.go table-driven rather than statistical.
package scheduler

import (
	"fmt"
	"sync"

	"github.com/kachicelestine/task-scheduler-go/internal/task"
)

// Worker is the scheduler's view of a worker: an identity, a current load,
// and how much work it may hold at once.
type Worker struct {
	ID       string `json:"id"`
	Load     int    `json:"load"`     // non-terminal tasks currently assigned
	Capacity int    `json:"capacity"` // most tasks it may hold at once
}

// HasRoom reports whether the worker can accept another task. A worker at
// capacity is not a candidate: the task stays pending and is offered again
// on the next dispatch tick.
func (w Worker) HasRoom() bool { return w.Load < w.Capacity }

// Decision pairs a task with the worker chosen to run it.
type Decision struct {
	TaskID   string
	WorkerID string
}

// Scheduler assigns pending tasks to available workers.
//
// Select reports false when it has nothing to do: no pending tasks, or no
// workers to run them on. Implementations must not mutate their arguments.
type Scheduler interface {
	Name() string
	Select(pending []task.Task, workers []Worker) (Decision, bool)
}

// New returns the scheduler registered under name. Names are the values
// accepted by the -algo flag and by POST /algorithm.
func New(name string) (Scheduler, error) {
	switch name {
	case RoundRobinName:
		return &RoundRobin{}, nil
	case PriorityName:
		return &Priority{}, nil
	case LeastLoadedName:
		return &LeastLoaded{}, nil
	default:
		return nil, fmt.Errorf("unknown algorithm %q (want %s, %s or %s)",
			name, RoundRobinName, PriorityName, LeastLoadedName)
	}
}

// Names lists every registered algorithm, in the order the dashboard shows them.
func Names() []string { return []string{RoundRobinName, PriorityName, LeastLoadedName} }

// Algorithm names.
const (
	RoundRobinName  = "roundrobin"
	PriorityName    = "priority"
	LeastLoadedName = "leastloaded"
)

// RoundRobin takes tasks in submission order and hands them to workers in
// rotation, so an equal number of tasks reaches every worker regardless of
// how long each one takes.
type RoundRobin struct {
	mu   sync.Mutex
	next int
}

func (r *RoundRobin) Name() string { return RoundRobinName }

func (r *RoundRobin) Select(pending []task.Task, workers []Worker) (Decision, bool) {
	if len(pending) == 0 || len(workers) == 0 {
		return Decision{}, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	w := workers[r.next%len(workers)]
	if !w.HasRoom() {
		// Wait for this worker rather than skipping it: the rotation stays
		// exact, so task N always lands on worker N mod len(workers).
		return Decision{}, false
	}
	r.next++
	return Decision{TaskID: pending[0].ID, WorkerID: w.ID}, true
}

// Priority runs the most urgent task first: the highest Priority value wins,
// and tasks of equal priority keep submission order. Workers are taken in
// rotation, so the ordering of work is the only thing this algorithm changes.
type Priority struct {
	mu   sync.Mutex
	next int
}

func (p *Priority) Name() string { return PriorityName }

func (p *Priority) Select(pending []task.Task, workers []Worker) (Decision, bool) {
	if len(pending) == 0 || len(workers) == 0 {
		return Decision{}, false
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	w := workers[p.next%len(workers)]
	if !w.HasRoom() {
		return Decision{}, false
	}

	best := pending[0]
	for _, t := range pending[1:] {
		if t.Priority > best.Priority { // strict >, so ties keep submission order
			best = t
		}
	}
	p.next++
	return Decision{TaskID: best.ID, WorkerID: w.ID}, true
}

// LeastLoaded takes tasks in submission order and sends each to whichever
// worker currently holds the fewest non-terminal tasks, so slow tasks do not
// leave one worker buried while another idles. Ties go to the lowest worker
// ID, which keeps the choice deterministic.
type LeastLoaded struct{}

func (l *LeastLoaded) Name() string { return LeastLoadedName }

func (l *LeastLoaded) Select(pending []task.Task, workers []Worker) (Decision, bool) {
	if len(pending) == 0 || len(workers) == 0 {
		return Decision{}, false
	}
	var best Worker
	found := false
	for _, w := range workers {
		if !w.HasRoom() {
			continue
		}
		if !found || w.Load < best.Load || (w.Load == best.Load && w.ID < best.ID) {
			best, found = w, true
		}
	}
	if !found {
		return Decision{}, false // every worker is full
	}
	return Decision{TaskID: pending[0].ID, WorkerID: best.ID}, true
}

// Plan makes as many decisions as the snapshot allows, applying each one to
// its own copy of the snapshot before making the next: the chosen task leaves
// the queue and the chosen worker's load goes up. The leader applies the
// whole plan in one write, so one round trip schedules a full batch.
//
// Plan stops at the first refusal. For round-robin and priority that means
// the next worker in rotation is full, and they wait for it rather than skip.
func Plan(s Scheduler, pending []task.Task, workers []Worker) []Decision {
	queue := append([]task.Task(nil), pending...)
	pool := append([]Worker(nil), workers...)
	var out []Decision
	for len(queue) > 0 {
		d, ok := s.Select(queue, pool)
		if !ok {
			break
		}
		out = append(out, d)
		for i := range queue {
			if queue[i].ID == d.TaskID {
				queue = append(queue[:i], queue[i+1:]...)
				break
			}
		}
		for i := range pool {
			if pool[i].ID == d.WorkerID {
				pool[i].Load++
				break
			}
		}
	}
	return out
}
