// Package task defines the Task entity and the states it moves through.
package task

import "time"

// State is a stage in the task lifecycle.
//
//	PENDING ──▶ DISPATCHED ──▶ RUNNING ──┬──▶ COMPLETED
//	   ▲             │             │      └──▶ FAILED      (attempts used up)
//	   └─────────────┴─────────────┘
//	     unclaimed, lease expired, or failed with attempts left
//
// A task goes back to PENDING when the worker it was dispatched to never
// claims it, when the lease on a running attempt runs out (the worker died,
// hung, or lost the database), or when an attempt fails and attempts remain.
type State string

const (
	StatePending    State = "PENDING"    // waiting for the scheduler (or for its retry time)
	StateDispatched State = "DISPATCHED" // assigned to a worker, not yet claimed by it
	StateRunning    State = "RUNNING"    // a worker holds a lease on it and is executing it
	StateCompleted  State = "COMPLETED"  // finished successfully
	StateFailed     State = "FAILED"     // every attempt failed: the dead-letter set

	// StateDeleted never appears on a task: a deleted task no longer exists.
	// It appears only in the event ledger, as the last thing recorded about
	// a task that a client removed.
	StateDeleted State = "DELETED"
)

// Terminal reports whether no further transition is possible.
func (s State) Terminal() bool { return s == StateCompleted || s == StateFailed }

// DefaultMaxAttempts is how many times a task may run before it is
// dead-lettered, when the client does not say.
const DefaultMaxAttempts = 3

// Task is a unit of work submitted by a client.
type Task struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Payload   string `json:"payload"`
	Priority  int    `json:"priority"` // higher value = more urgent
	State     State  `json:"state"`
	WorkerID  string `json:"worker_id,omitempty"`
	Algorithm string `json:"algorithm,omitempty"` // algorithm that last dispatched it
	Result    string `json:"result,omitempty"`
	Error     string `json:"error,omitempty"` // set only when FAILED

	// Attempts counts executions that have begun; MaxAttempts caps them.
	Attempts    int `json:"attempts"`
	MaxAttempts int `json:"max_attempts"`
	// LastError is the most recent attempt's error, kept while retrying.
	LastError string `json:"last_error,omitempty"`
	// Fence goes up by one on every dispatch and never goes down. A worker
	// may record an outcome only for the fence it was given, so a worker
	// that lost its lease cannot overwrite the work of the one that
	// replaced it.
	Fence int64 `json:"fence"`
	// RetryAt is when a PENDING task becomes eligible again after a failure.
	RetryAt time.Time `json:"retry_at,omitzero"`
	// LeaseExpiresAt is when the current dispatch or attempt is given up on
	// unless the worker renews it.
	LeaseExpiresAt time.Time `json:"lease_expires_at,omitzero"`

	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Event is one transition in a task's life, as recorded in the append-only
// ledger. Events are never updated or deleted, and they outlive the task they
// describe: deleting a task records a final event rather than erasing them.
type Event struct {
	Seq       int64     `json:"seq"`
	TaskID    string    `json:"task_id"`
	From      State     `json:"from_state,omitempty"`
	To        State     `json:"to_state"`
	WorkerID  string    `json:"worker_id,omitempty"`
	Algorithm string    `json:"algorithm,omitempty"`
	Fence     int64     `json:"fence,omitempty"` // the dispatch this transition belongs to
	Epoch     int64     `json:"epoch,omitempty"` // the leader term that made it, for dispatches and recovery
	Detail    string    `json:"detail,omitempty"`
	At        time.Time `json:"at"`
}
