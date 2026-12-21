package store

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/kachicelestine/task-scheduler-go/internal/task"
)

// Memory keeps every task in a map behind a mutex. It needs no setup and is
// the default, so the system runs with nothing installed -- but it forgets
// everything when the process stops. Use -store postgres for durability.
type Memory struct {
	mu     sync.RWMutex
	tasks  map[string]task.Task
	events []task.Event
	seq    int
	evSeq  int64
	now    func() time.Time
}

// NewMemory returns an empty in-memory store.
func NewMemory() *Memory {
	return &Memory{tasks: make(map[string]task.Task), now: time.Now}
}

func (m *Memory) Backend() string { return "memory" }
func (m *Memory) Close() error    { return nil }

// record appends to the ledger. Callers must hold the write lock.
func (m *Memory) record(t task.Task, from, to task.State, detail string) {
	m.evSeq++
	m.events = append(m.events, task.Event{
		Seq: m.evSeq, TaskID: t.ID, From: from, To: to,
		WorkerID: t.WorkerID, Algorithm: t.Algorithm,
		Detail: detail, At: m.now().UTC(),
	})
}

func (m *Memory) Create(_ context.Context, name, payload string, priority int) (task.Task, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.seq++
	now := m.now().UTC()
	t := task.Task{
		ID:        fmt.Sprintf("task-%06d", m.seq),
		Name:      name,
		Payload:   payload,
		Priority:  priority,
		State:     task.StatePending,
		CreatedAt: now,
		UpdatedAt: now,
	}
	m.tasks[t.ID] = t
	m.record(t, "", task.StatePending, "submitted")
	return t, nil
}

func (m *Memory) Get(_ context.Context, id string) (task.Task, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	t, ok := m.tasks[id]
	if !ok {
		return task.Task{}, ErrNotFound
	}
	return t, nil
}

func (m *Memory) Update(_ context.Context, id string, mutate func(*task.Task)) (task.Task, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	t, ok := m.tasks[id]
	if !ok {
		return task.Task{}, ErrNotFound
	}
	before := t.State
	mutate(&t)
	t.UpdatedAt = m.now().UTC()
	m.tasks[id] = t
	if t.State != before {
		m.record(t, before, t.State, "")
	}
	return t, nil
}

func (m *Memory) Delete(_ context.Context, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	t, ok := m.tasks[id]
	if !ok {
		return ErrNotFound
	}
	delete(m.tasks, id)
	m.record(t, t.State, task.StateDeleted, "deleted by client")
	return nil
}

func (m *Memory) List(_ context.Context) ([]task.Task, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	out := make([]task.Task, 0, len(m.tasks))
	for _, t := range m.tasks {
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

func (m *Memory) Pending(ctx context.Context) ([]task.Task, error) {
	all, err := m.List(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]task.Task, 0, len(all))
	for _, t := range all {
		if t.State == task.StatePending {
			out = append(out, t)
		}
	}
	return out, nil
}

func (m *Memory) LoadByWorker(_ context.Context) (map[string]int, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	load := make(map[string]int)
	for _, t := range m.tasks {
		if t.WorkerID != "" && !t.State.Terminal() {
			load[t.WorkerID]++
		}
	}
	return load, nil
}

func (m *Memory) Events(_ context.Context, taskID string) ([]task.Event, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	out := make([]task.Event, 0, 8)
	for _, e := range m.events {
		if e.TaskID == taskID {
			out = append(out, e)
		}
	}
	return out, nil
}

// RegisterWorker is a no-op: an in-memory pool cannot outlive the process
// that owns it, so there is nothing to register it with.
func (m *Memory) RegisterWorker(context.Context, string, int) error { return nil }

// Heartbeat is a no-op for the same reason.
func (m *Memory) Heartbeat(context.Context, string) error { return nil }

// RequeueOrphans always finds none: an empty map has nothing left over.
func (m *Memory) RequeueOrphans(context.Context) (int, error) { return 0, nil }
