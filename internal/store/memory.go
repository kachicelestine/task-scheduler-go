package store

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sort"
	"sync"
	"time"

	"github.com/kachicelestine/task-scheduler-go/internal/task"
)

// Memory implements Store with maps behind one mutex. It needs no setup and
// loses everything when the process stops, and since nothing outside the
// process can reach it, workers must run inside the coordinator. It exists
// for trying the system out and for tests; the conformance suite holds it to
// exactly the behaviour of the PostgreSQL store.
type Memory struct {
	mu      sync.Mutex
	tasks   map[string]*memTask
	events  []task.Event
	workers map[string]*Worker
	leader  memLeader
	terms   []memTerm
	coords  map[string]*Coordinator
	seq     int
	evSeq   int64
	now     func() time.Time
	wake    hub
}

type memTask struct {
	task.Task
	seq int
}

type memLeader struct {
	holder    string
	epoch     int64
	algorithm string
	expires   time.Time
}

type memTerm struct {
	epoch    int64
	holder   string
	began    time.Time
	expires  time.Time
	resigned bool
}

// NewMemory returns an empty in-memory store.
func NewMemory() *Memory {
	return &Memory{
		tasks:   make(map[string]*memTask),
		workers: make(map[string]*Worker),
		coords:  make(map[string]*Coordinator),
		leader:  memLeader{algorithm: "roundrobin"},
		now:     time.Now,
	}
}

func (m *Memory) Backend() string { return "memory" }
func (m *Memory) Close() error    { return nil }

// WakeOnDispatch implements Waker.
func (m *Memory) WakeOnDispatch(ctx context.Context, workerID string) <-chan struct{} {
	return m.wake.subscribe(ctx, workerID)
}

// WakeOnChange implements Waker.
func (m *Memory) WakeOnChange(ctx context.Context) <-chan struct{} {
	return m.wake.subscribe(ctx, "")
}

// record appends to the ledger. Callers hold the lock.
func (m *Memory) record(t *memTask, from, to task.State, workerID string, epoch int64, detail string) {
	m.evSeq++
	m.events = append(m.events, task.Event{
		Seq: m.evSeq, TaskID: t.ID, From: from, To: to,
		WorkerID: workerID, Algorithm: t.Algorithm, Fence: t.Fence, Epoch: epoch,
		Detail: detail, At: m.now(),
	})
}

// backoff draws a delay the same way the SQL function retry_delay does.
func backoff(r Retry, attempts int) time.Duration {
	ceiling := r.Ceiling(attempts)
	if ceiling <= 0 {
		return 0
	}
	return time.Duration(rand.Int64N(int64(ceiling) + 1))
}

// endAttempt applies a failed or abandoned attempt: back to PENDING after a
// backoff while attempts remain, otherwise FAILED. Callers hold the lock.
func (m *Memory) endAttempt(t *memTask, reason string, retry Retry) {
	now := m.now()
	t.LastError = reason
	t.LeaseExpiresAt = time.Time{}
	t.UpdatedAt = now
	if t.Attempts < t.MaxAttempts {
		t.State = task.StatePending
		t.WorkerID = ""
		t.RetryAt = now.Add(backoff(retry, t.Attempts))
		return
	}
	t.State = task.StateFailed
	t.Error = reason
}

func (m *Memory) sorted(keep func(*memTask) bool) []*memTask {
	out := make([]*memTask, 0, len(m.tasks))
	for _, t := range m.tasks {
		if keep(t) {
			out = append(out, t)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].seq < out[j].seq })
	return out
}

// --- clients ---

func (m *Memory) Create(_ context.Context, nt NewTask) (task.Task, error) {
	nt, err := nt.normalized()
	if err != nil {
		return task.Task{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	m.seq++
	now := m.now()
	t := &memTask{seq: m.seq, Task: task.Task{
		ID:          fmt.Sprintf("task-%06d", m.seq),
		Name:        nt.Name,
		Payload:     nt.Payload,
		Priority:    nt.Priority,
		State:       task.StatePending,
		MaxAttempts: nt.MaxAttempts,
		CreatedAt:   now,
		UpdatedAt:   now,
	}}
	m.tasks[t.ID] = t
	m.record(t, "", task.StatePending, "", 0, "submitted")
	m.wake.wakeChange()
	return t.Task, nil
}

func (m *Memory) Get(_ context.Context, id string) (task.Task, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, ok := m.tasks[id]
	if !ok {
		return task.Task{}, ErrNotFound
	}
	return t.Task, nil
}

func (m *Memory) List(_ context.Context, opt ListOptions) ([]task.Task, error) {
	limit := opt.Limit
	if limit <= 0 {
		limit = 500
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	all := m.sorted(func(t *memTask) bool { return opt.State == "" || t.State == opt.State })
	out := make([]task.Task, 0, min(limit, len(all)))
	for i := len(all) - 1; i >= 0 && len(out) < limit; i-- {
		out = append(out, all[i].Task)
	}
	return out, nil
}

func (m *Memory) Counts(context.Context) (map[task.State]int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[task.State]int)
	for _, t := range m.tasks {
		out[t.State]++
	}
	return out, nil
}

func (m *Memory) Delete(_ context.Context, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, ok := m.tasks[id]
	if !ok {
		return ErrNotFound
	}
	delete(m.tasks, id)
	m.record(t, t.State, task.StateDeleted, t.WorkerID, 0, "deleted by client")
	return nil
}

func (m *Memory) Events(_ context.Context, taskID string) ([]task.Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]task.Event, 0, 8)
	for _, e := range m.events {
		if e.TaskID == taskID {
			out = append(out, e)
		}
	}
	return out, nil
}

func (m *Memory) Retry(_ context.Context, id string) (task.Task, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, ok := m.tasks[id]
	if !ok {
		return task.Task{}, ErrNotFound
	}
	if t.State != task.StateFailed {
		return task.Task{}, ErrNotRetryable
	}
	t.State = task.StatePending
	t.Attempts = 0
	t.Error = ""
	t.WorkerID = ""
	t.RetryAt = time.Time{}
	t.UpdatedAt = m.now()
	m.record(t, task.StateFailed, task.StatePending, "", 0, "retried by client")
	m.wake.wakeChange()
	return t.Task, nil
}

// --- coordinators ---

func (m *Memory) Lead(_ context.Context, id string, ttl time.Duration) (Term, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.now()
	l := &m.leader
	live := l.expires.After(now)
	if live && l.holder != id {
		return m.currentTerm(), ErrNotLeader
	}
	if !live {
		l.epoch++
		l.holder = id
		m.terms = append(m.terms, memTerm{epoch: l.epoch, holder: id, began: now})
	}
	l.expires = now.Add(ttl)
	m.terms[len(m.terms)-1].expires = l.expires
	return Term{Holder: l.holder, Epoch: l.epoch, Algorithm: l.algorithm, ExpiresAt: l.expires}, nil
}

// currentTerm reports the leader; Holder is empty when the lease has run
// out. Callers hold the lock.
func (m *Memory) currentTerm() Term {
	l := m.leader
	t := Term{Epoch: l.epoch, Algorithm: l.algorithm}
	if l.expires.After(m.now()) {
		t.Holder, t.ExpiresAt = l.holder, l.expires
	}
	return t
}

func (m *Memory) Resign(_ context.Context, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	if m.leader.holder == id && m.leader.expires.After(now) {
		m.leader.expires = now
		last := &m.terms[len(m.terms)-1]
		last.expires, last.resigned = now, true
	}
	return nil
}

func (m *Memory) Announce(_ context.Context, id, addr string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	c, ok := m.coords[id]
	if !ok {
		c = &Coordinator{ID: id, StartedAt: now}
		m.coords[id] = c
	}
	c.Addr, c.LastSeen = addr, now
	return nil
}

func (m *Memory) Cluster(_ context.Context, seenWithin time.Duration) (Cluster, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	c := Cluster{Leader: m.currentTerm(), Coordinators: []Coordinator{}}
	cutoff := m.now().Add(-seenWithin)
	for _, co := range m.coords {
		if co.LastSeen.After(cutoff) {
			c.Coordinators = append(c.Coordinators, *co)
		}
	}
	sort.Slice(c.Coordinators, func(i, j int) bool { return c.Coordinators[i].ID < c.Coordinators[j].ID })
	return c, nil
}

func (m *Memory) SetAlgorithm(_ context.Context, name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.leader.algorithm = name
	return nil
}

// checkTerm mirrors the SQL fence. Callers hold the lock, which is what
// serializes this term's writes against a takeover.
func (m *Memory) checkTerm(term Term) error {
	l := m.leader
	if l.holder != term.Holder || l.epoch != term.Epoch || !l.expires.After(m.now()) {
		return ErrNotLeader
	}
	return nil
}

// --- the leader ---

func (m *Memory) Dispatchable(_ context.Context, limit int, byPriority bool) ([]task.Task, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	ready := m.sorted(func(t *memTask) bool {
		return t.State == task.StatePending && !t.RetryAt.After(now)
	})
	if byPriority {
		sort.SliceStable(ready, func(i, j int) bool { return ready[i].Priority > ready[j].Priority })
	}
	out := make([]task.Task, 0, min(limit, len(ready)))
	for _, t := range ready[:min(limit, len(ready))] {
		out = append(out, t.Task)
	}
	return out, nil
}

func (m *Memory) Workers(_ context.Context) ([]Worker, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	load := make(map[string]int)
	for _, t := range m.tasks {
		if t.State == task.StateDispatched || t.State == task.StateRunning {
			load[t.WorkerID]++
		}
	}
	out := make([]Worker, 0, len(m.workers))
	for _, w := range m.workers {
		c := *w
		c.Load = load[w.ID]
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

func (m *Memory) Dispatch(_ context.Context, term Term, as []Assignment, claimTTL time.Duration) (int, error) {
	if len(as) == 0 {
		return 0, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkTerm(term); err != nil {
		return 0, err
	}
	now := m.now()
	n := 0
	for _, a := range as {
		t, ok := m.tasks[a.TaskID]
		w, alive := m.workers[a.WorkerID]
		if !ok || t.State != task.StatePending || t.RetryAt.After(now) || !alive || w.State != WorkerAlive {
			continue
		}
		t.State = task.StateDispatched
		t.WorkerID = a.WorkerID
		t.Algorithm = term.Algorithm
		t.Fence++
		t.LeaseExpiresAt = now.Add(claimTTL)
		t.RetryAt = time.Time{}
		t.UpdatedAt = now
		m.record(t, task.StatePending, task.StateDispatched, a.WorkerID, term.Epoch, "")
		m.wake.wakeWorker(a.WorkerID)
		n++
	}
	return n, nil
}

func (m *Memory) Reap(_ context.Context, term Term, deadAfter time.Duration, retry Retry) (Reaped, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkTerm(term); err != nil {
		return Reaped{}, err
	}
	now := m.now()
	var out Reaped

	for _, w := range m.workers {
		if w.State == WorkerAlive && !w.LastHeartbeat.After(now.Add(-deadAfter)) {
			w.State = WorkerDead
			out.WorkersLost++
		}
	}

	for _, t := range m.sorted(func(t *memTask) bool { return t.State == task.StateDispatched }) {
		state := "UNKNOWN"
		if w, ok := m.workers[t.WorkerID]; ok {
			state = w.State
		}
		if t.LeaseExpiresAt.After(now) && state == WorkerAlive {
			continue
		}
		detail := "not claimed before the claim deadline"
		if state != WorkerAlive {
			detail = "returned unclaimed: worker is " + state
		}
		from := t.WorkerID
		t.State, t.WorkerID, t.LeaseExpiresAt, t.UpdatedAt = task.StatePending, "", time.Time{}, now
		m.record(t, task.StateDispatched, task.StatePending, from, term.Epoch, detail)
		out.Unclaimed++
	}

	for _, t := range m.sorted(func(t *memTask) bool {
		return t.State == task.StateRunning && !t.LeaseExpiresAt.After(now)
	}) {
		from := t.WorkerID
		m.endAttempt(t, "lease expired: worker "+from+" stopped renewing it", retry)
		outcome := "retrying"
		if t.State == task.StateFailed {
			outcome = "dead-lettered"
			out.DeadLettered++
		} else {
			out.Retried++
		}
		m.record(t, task.StateRunning, t.State, from, term.Epoch,
			fmt.Sprintf("lease expired on attempt %d of %d; %s", t.Attempts, t.MaxAttempts, outcome))
	}
	return out, nil
}

// --- workers ---

func (m *Memory) RegisterWorker(_ context.Context, id string, capacity int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.workers[id] = &Worker{ID: id, Capacity: capacity, State: WorkerAlive, LastHeartbeat: m.now()}
	m.wake.wakeChange()
	return nil
}

func (m *Memory) Heartbeat(_ context.Context, workerID string, held []Held, runTTL time.Duration) ([]Held, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	w, ok := m.workers[workerID]
	if !ok {
		return nil, ErrUnknownWorker
	}
	now := m.now()
	w.LastHeartbeat, w.State = now, WorkerAlive

	var lost []Held
	for _, h := range held {
		t, ok := m.tasks[h.TaskID]
		if !ok || t.State != task.StateRunning || t.WorkerID != workerID || t.Fence != h.Fence {
			lost = append(lost, h)
			continue
		}
		t.LeaseExpiresAt = now.Add(runTTL)
	}
	return lost, nil
}

func (m *Memory) Claim(_ context.Context, workerID string, max int, runTTL time.Duration) ([]task.Task, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	var out []task.Task
	for _, t := range m.sorted(func(t *memTask) bool {
		return t.State == task.StateDispatched && t.WorkerID == workerID
	}) {
		if len(out) == max {
			break
		}
		t.State = task.StateRunning
		t.Attempts++
		t.LeaseExpiresAt = now.Add(runTTL)
		t.UpdatedAt = now
		m.record(t, task.StateDispatched, task.StateRunning, workerID, 0,
			fmt.Sprintf("attempt %d of %d", t.Attempts, t.MaxAttempts))
		out = append(out, t.Task)
	}
	return out, nil
}

// held returns the task if workerID holds it under fence h. Callers hold the lock.
func (m *Memory) held(workerID string, h Held) (*memTask, bool) {
	t, ok := m.tasks[h.TaskID]
	if !ok || t.State != task.StateRunning || t.WorkerID != workerID || t.Fence != h.Fence {
		return nil, false
	}
	return t, true
}

func (m *Memory) Complete(_ context.Context, workerID string, h Held, result string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, ok := m.held(workerID, h)
	if !ok {
		return ErrLeaseLost
	}
	t.State, t.Result, t.Error = task.StateCompleted, result, ""
	t.LeaseExpiresAt, t.UpdatedAt = time.Time{}, m.now()
	m.record(t, task.StateRunning, task.StateCompleted, workerID, 0, result)
	m.wake.wakeChange()
	return nil
}

func (m *Memory) Fail(_ context.Context, workerID string, h Held, msg string, retry Retry) (task.State, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, ok := m.held(workerID, h)
	if !ok {
		return "", ErrLeaseLost
	}
	m.endAttempt(t, msg, retry)
	suffix := ""
	if t.State == task.StateFailed {
		suffix = "; dead-lettered"
	}
	m.record(t, task.StateRunning, t.State, workerID, 0,
		fmt.Sprintf("attempt %d of %d failed%s: %s", t.Attempts, t.MaxAttempts, suffix, msg))
	m.wake.wakeChange()
	return t.State, nil
}

func (m *Memory) Leave(_ context.Context, workerID string) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if w, ok := m.workers[workerID]; ok {
		w.State = WorkerLeft
	}
	now := m.now()
	n := 0
	for _, t := range m.sorted(func(t *memTask) bool {
		return t.WorkerID == workerID && (t.State == task.StateDispatched || t.State == task.StateRunning)
	}) {
		from := t.State
		detail := "worker left before claiming it"
		if from == task.StateRunning {
			t.Attempts--
			detail = "worker left: attempt interrupted, not counted"
		}
		t.State, t.WorkerID, t.LeaseExpiresAt, t.UpdatedAt = task.StatePending, "", time.Time{}, now
		m.record(t, from, task.StatePending, workerID, 0, detail)
		n++
	}
	if n > 0 {
		m.wake.wakeChange()
	}
	return n, nil
}
