// Package store owns task state, and with it the protocol that keeps a task
// on exactly one worker at a time while coordinators and workers come and go.
//
// One interface, two implementations, one conformance suite:
//
//	Memory    a map behind a mutex. No setup; one process; nothing survives.
//	Postgres  tables in PostgreSQL. Durable, shared by every coordinator and
//	          worker process, and the only thing they coordinate through.
//
// The protocol, in one paragraph. Coordinators compete for a leadership lease;
// the holder's term carries an epoch, and every scheduling write is checked
// against that epoch inside the database, so a deposed leader's writes do
// nothing. The leader dispatches a PENDING task to a worker by raising the
// task's fence and giving it a short claim lease. The worker claims it
// (DISPATCHED → RUNNING), which starts an attempt with a longer lease that its
// heartbeat keeps renewing. An outcome is accepted only from that worker with
// that fence, so a worker that lost its lease cannot overwrite the work of the
// one that replaced it. The leader also reaps: unclaimed dispatches and
// expired attempts go back to PENDING, with backoff, until the task's
// attempts are used up and it is dead-lettered as FAILED. Every time
// comparison uses the store's clock (the database's now()), never a process's.
package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/kachicelestine/task-scheduler-go/internal/task"
)

var (
	// ErrNotFound is returned for any operation naming a task that does not exist.
	ErrNotFound = errors.New("task not found")
	// ErrInvalid wraps every reason a submission is refused.
	ErrInvalid = errors.New("invalid task")
	// ErrUnknownWorker means a worker heartbeat named no registered worker;
	// the worker should register again.
	ErrUnknownWorker = errors.New("worker is not registered")
	// ErrLeaseLost means the caller no longer holds the task: it was reaped
	// and requeued, dispatched again, or deleted. The outcome is discarded.
	ErrLeaseLost = errors.New("lease lost: the task is no longer held by this worker")
	// ErrNotLeader means the caller's term has ended, or never began.
	ErrNotLeader = errors.New("not the leader")
	// ErrNotRetryable is returned when a client asks to retry a task that has
	// not failed.
	ErrNotRetryable = errors.New("only a FAILED task can be retried")
)

// NewTask is what a client submits.
type NewTask struct {
	Name        string
	Payload     string
	Priority    int
	MaxAttempts int // 0 means task.DefaultMaxAttempts
}

// MaxAttemptsLimit is the most attempts a task may ask for.
const MaxAttemptsLimit = 100

// normalized checks a submission and fills in its defaults. Both
// implementations call it, so they refuse the same things.
func (n NewTask) normalized() (NewTask, error) {
	if strings.TrimSpace(n.Name) == "" {
		return n, fmt.Errorf("%w: name is required", ErrInvalid)
	}
	if n.MaxAttempts == 0 {
		n.MaxAttempts = task.DefaultMaxAttempts
	}
	if n.MaxAttempts < 1 || n.MaxAttempts > MaxAttemptsLimit {
		return n, fmt.Errorf("%w: max_attempts must be between 1 and %d", ErrInvalid, MaxAttemptsLimit)
	}
	return n, nil
}

// Term is a coordinator's tenure as leader. Epoch rises with every change of
// leader; scheduling writes carry it and are refused once it is stale.
type Term struct {
	Holder    string    `json:"holder"`
	Epoch     int64     `json:"epoch"`
	Algorithm string    `json:"algorithm"` // the cluster-wide scheduling algorithm
	ExpiresAt time.Time `json:"expires_at"`
}

// Cluster is what any coordinator can report about the whole system.
type Cluster struct {
	Leader       Term          `json:"leader"` // zero Holder when nobody leads
	Coordinators []Coordinator `json:"coordinators"`
}

// Coordinator is one coordinator process, as last reported by itself.
type Coordinator struct {
	ID        string    `json:"id"`
	Addr      string    `json:"addr"`
	StartedAt time.Time `json:"started_at"`
	LastSeen  time.Time `json:"last_seen"`
}

// Worker is the registry's view of one worker process.
type Worker struct {
	ID            string    `json:"id"`
	Capacity      int       `json:"capacity"`
	Load          int       `json:"load"`  // DISPATCHED + RUNNING tasks held
	State         string    `json:"state"` // ALIVE, DEAD (missed heartbeats) or LEFT (shut down cleanly)
	LastHeartbeat time.Time `json:"last_heartbeat"`
}

// Worker states.
const (
	WorkerAlive = "ALIVE"
	WorkerDead  = "DEAD"
	WorkerLeft  = "LEFT"
)

// Assignment is one scheduling decision for Dispatch to apply.
type Assignment struct {
	TaskID   string
	WorkerID string
}

// Held names one attempt a worker is executing: the task and the fence it
// was given. Heartbeats renew these; outcomes are recorded against them.
type Held struct {
	TaskID string
	Fence  int64
}

// Timing is how long each lease lasts. The leader sets ClaimTTL when it
// dispatches; a worker sets RunTTL when it claims and on every renewal.
type Timing struct {
	ClaimTTL time.Duration // DISPATCHED → back to PENDING if not claimed in time
	RunTTL   time.Duration // RUNNING → retried or dead-lettered if not renewed in time
}

// Retry is the backoff between attempts: full jitter, a random delay between
// zero and min(Cap, Base × 2^(attempts−1)), so a burst of failures does not
// come back as a burst of retries.
type Retry struct {
	Base time.Duration
	Cap  time.Duration
}

// Ceiling is the longest delay Retry allows before the given attempt.
func (r Retry) Ceiling(attempts int) time.Duration {
	if attempts < 1 {
		attempts = 1
	}
	d := r.Base
	for i := 1; i < attempts && d < r.Cap; i++ {
		d *= 2
	}
	return min(d, r.Cap)
}

// Reaped is what one recovery pass did.
type Reaped struct {
	WorkersLost  int `json:"workers_lost"`  // ALIVE workers marked DEAD for missing heartbeats
	Unclaimed    int `json:"unclaimed"`     // dispatches never claimed, returned to PENDING
	Retried      int `json:"retried"`       // attempts whose lease ran out, returned to PENDING
	DeadLettered int `json:"dead_lettered"` // attempts whose lease ran out with none left
}

// ListOptions narrows List.
type ListOptions struct {
	State task.State // empty for every state
	Limit int        // 0 for the default of 500
}

// Store is the persistence contract, and the coordination protocol with it.
// Every method takes a context: one implementation talks to a database over
// a socket, and no loop may block on it forever.
type Store interface {
	// --- clients ---

	// Create records a new task in the PENDING state.
	Create(ctx context.Context, t NewTask) (task.Task, error)
	// Get returns one task, or ErrNotFound.
	Get(ctx context.Context, id string) (task.Task, error)
	// List returns tasks, newest first.
	List(ctx context.Context, opt ListOptions) ([]task.Task, error)
	// Counts returns how many tasks are in each state.
	Counts(ctx context.Context) (map[task.State]int, error)
	// Delete forgets a task, recording a final DELETED event. A worker still
	// executing it will find its lease lost.
	Delete(ctx context.Context, id string) error
	// Events returns one task's history, oldest first. It outlives the task.
	Events(ctx context.Context, taskID string) ([]task.Event, error)
	// Retry sends a dead-lettered (FAILED) task back to PENDING with its
	// attempts reset. Its fence keeps rising.
	Retry(ctx context.Context, id string) (task.Task, error)

	// --- coordinators ---

	// Lead acquires leadership, or renews it if the caller already holds it.
	// It returns ErrNotLeader while another coordinator's lease is live.
	Lead(ctx context.Context, coordinatorID string, ttl time.Duration) (Term, error)
	// Resign gives up leadership at once, so a follower need not wait out the lease.
	Resign(ctx context.Context, coordinatorID string) error
	// Announce records that a coordinator is up and where it serves the API.
	Announce(ctx context.Context, coordinatorID, addr string) error
	// Cluster reports the leader and the coordinators seen within the last ttl.
	Cluster(ctx context.Context, seenWithin time.Duration) (Cluster, error)
	// SetAlgorithm changes the cluster-wide algorithm. The leader picks it
	// up when it next renews its term.
	SetAlgorithm(ctx context.Context, name string) error

	// --- the leader (every call is refused once term is stale) ---

	// Dispatchable returns PENDING tasks whose retry time has come, oldest
	// first, or most urgent first when byPriority is set.
	Dispatchable(ctx context.Context, limit int, byPriority bool) ([]task.Task, error)
	// Workers returns the worker registry with each worker's current load.
	Workers(ctx context.Context) ([]Worker, error)
	// Dispatch applies assignments: each named task, if still PENDING, is
	// handed to its worker with a fresh fence and a claim lease. It returns
	// how many were applied.
	Dispatch(ctx context.Context, term Term, as []Assignment, claimTTL time.Duration) (int, error)
	// Reap marks workers silent for longer than deadAfter as DEAD, returns
	// unclaimed or orphaned dispatches to PENDING, and retries or
	// dead-letters attempts whose lease has run out.
	Reap(ctx context.Context, term Term, deadAfter time.Duration, retry Retry) (Reaped, error)

	// --- workers ---

	// RegisterWorker records a worker as ALIVE with the given capacity.
	RegisterWorker(ctx context.Context, workerID string, capacity int) error
	// Heartbeat stamps the worker as alive (reviving it if it had been
	// declared DEAD) and renews the leases on the attempts it holds. It
	// returns the ones it no longer holds, which the worker must abandon.
	Heartbeat(ctx context.Context, workerID string, held []Held, runTTL time.Duration) (lost []Held, err error)
	// Claim starts up to max of the tasks dispatched to this worker: each
	// becomes RUNNING, uses an attempt, and gets a run lease.
	Claim(ctx context.Context, workerID string, max int, runTTL time.Duration) ([]task.Task, error)
	// Complete records a successful attempt. ErrLeaseLost if h is stale.
	Complete(ctx context.Context, workerID string, h Held, result string) error
	// Fail records a failed attempt: the task returns to PENDING after a
	// backoff if it has attempts left, or is dead-lettered as FAILED. It
	// returns the state the task moved to. ErrLeaseLost if h is stale.
	Fail(ctx context.Context, workerID string, h Held, msg string, retry Retry) (task.State, error)
	// Leave marks the worker LEFT and returns its unclaimed dispatches to
	// PENDING without using an attempt. It returns how many it released.
	Leave(ctx context.Context, workerID string) (int, error)

	// Backend names the implementation, for logs and the dashboard.
	Backend() string
	// Close releases any resources held.
	Close() error
}
