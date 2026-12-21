// Package store owns task state.
//
// The package exposes one interface with two implementations:
//
//	Memory    a map behind a mutex. No setup, nothing survives a restart.
//	Postgres  three tables in PostgreSQL. Durable, auditable, queryable.
//
// Nothing above this package knows which one it is talking to, which is what
// lets `-store memory` and `-store postgres` be the same program. The same
// seam is where the Raft FSM arrives in Phase 4.
//
// Why a database at all, when the design puts live state in the Raft FSM:
// the FSM answers "what is true now" for the tasks currently in flight, and
// has to, because that is the state consensus is reached over. PostgreSQL
// answers the two questions the FSM is the wrong tool for -- "what happened,
// in what order" (the append-only ledger in task_events) and "how did the
// three algorithms actually compare" (the reporting views). It is written by
// whichever coordinator is the leader, it is never on the path of a
// scheduling decision, and the scheduler keeps working if it is down.
package store

import (
	"context"
	"errors"

	"github.com/kachicelestine/task-scheduler-go/internal/task"
)

// ErrNotFound is returned for any operation naming a task that does not exist.
var ErrNotFound = errors.New("task not found")

// Store is the persistence contract. Every method takes a context because one
// implementation talks to a database over a socket, and a scheduling loop must
// never be able to block on it forever.
type Store interface {
	// Create records a new task in the PENDING state.
	Create(ctx context.Context, name, payload string, priority int) (task.Task, error)

	// Get returns one task, or ErrNotFound.
	Get(ctx context.Context, id string) (task.Task, error)

	// Update applies mutate to the stored task atomically and records the
	// resulting state transition in the ledger. Returns ErrNotFound if the
	// task disappeared -- which happens legitimately when a client deletes a
	// task while a worker is running it.
	Update(ctx context.Context, id string, mutate func(*task.Task)) (task.Task, error)

	// Delete forgets a task, recording a final DELETED event.
	Delete(ctx context.Context, id string) error

	// List returns every task in submission order.
	List(ctx context.Context) ([]task.Task, error)

	// Pending returns the PENDING tasks in submission order.
	Pending(ctx context.Context) ([]task.Task, error)

	// LoadByWorker counts each worker's non-terminal tasks. This is the
	// number the least-loaded algorithm balances on.
	LoadByWorker(ctx context.Context) (map[string]int, error)

	// Events returns one task's history, oldest first.
	Events(ctx context.Context, taskID string) ([]task.Event, error)

	// RegisterWorker records a worker as available to run work.
	RegisterWorker(ctx context.Context, id string, capacity int) error

	// Heartbeat stamps a worker as still alive. Phase 3 turns a stale stamp
	// into failure detection; Phase 1 only keeps the stamp current.
	Heartbeat(ctx context.Context, id string) error

	// RequeueOrphans returns tasks that were mid-flight when the coordinator
	// last stopped back to PENDING, and reports how many it moved. A task
	// assigned to a worker that no longer exists is otherwise stranded.
	RequeueOrphans(ctx context.Context) (int, error)

	// Backend names the implementation, for logs and the dashboard.
	Backend() string

	// Close releases any resources held.
	Close() error
}
