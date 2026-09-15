// Package task defines the Task entity and the states it moves through.
package task

import "time"

// State is a stage in the task lifecycle.
//
//	PENDING -> DISPATCHED -> RUNNING -> COMPLETED
//	                                 -> FAILED
type State string

const (
	StatePending    State = "PENDING"    // accepted by the API, not yet assigned
	StateDispatched State = "DISPATCHED" // assigned to a worker, not yet started
	StateRunning    State = "RUNNING"    // worker is executing it
	StateCompleted  State = "COMPLETED"  // finished successfully
	StateFailed     State = "FAILED"     // finished with an error

	// StateDeleted never appears on a task: a deleted task no longer exists.
	// It appears only in the event ledger, as the last thing recorded about
	// a task that a client removed.
	StateDeleted State = "DELETED"
)

// Terminal reports whether no further transition is possible.
func (s State) Terminal() bool { return s == StateCompleted || s == StateFailed }

// Task is a unit of work submitted by a client.
type Task struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Payload   string    `json:"payload"`
	Priority  int       `json:"priority"` // higher value = more urgent
	State     State     `json:"state"`
	WorkerID  string    `json:"worker_id,omitempty"`
	Algorithm string    `json:"algorithm,omitempty"` // algorithm that dispatched it
	Result    string    `json:"result,omitempty"`
	Error     string    `json:"error,omitempty"`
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
	Detail    string    `json:"detail,omitempty"`
	At        time.Time `json:"at"`
}
