package scheduler

import (
	"testing"

	"github.com/kachicelestine/task-scheduler-go/internal/task"
)

func tasks(specs ...[2]int) []task.Task {
	// each spec is {sequence, priority}; IDs sort in submission order
	out := make([]task.Task, 0, len(specs))
	for _, s := range specs {
		out = append(out, task.Task{
			ID:       idOf(s[0]),
			Priority: s[1],
			State:    task.StatePending,
		})
	}
	return out
}

func idOf(n int) string { return string(rune('a'+n-1)) + "-task" }

// workers builds a worker list with the given loads and effectively
// unlimited capacity, so a case only exercises capacity when it says so.
func workers(loads ...int) []Worker {
	out := make([]Worker, 0, len(loads))
	for i, l := range loads {
		out = append(out, Worker{ID: string(rune('1' + i)), Load: l, Capacity: 1000})
	}
	return out
}

// full builds a worker list where every worker is at capacity.
func full(n int) []Worker {
	out := make([]Worker, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, Worker{ID: string(rune('1' + i)), Load: 2, Capacity: 2})
	}
	return out
}

func TestSelect(t *testing.T) {
	cases := []struct {
		name       string
		sched      Scheduler
		pending    []task.Task
		workers    []Worker
		wantTask   string
		wantWorker string
		wantOK     bool
	}{
		{
			name:    "no pending tasks means no decision",
			sched:   &RoundRobin{},
			pending: nil, workers: workers(0, 0),
			wantOK: false,
		},
		{
			name:    "no workers means no decision",
			sched:   &LeastLoaded{},
			pending: tasks([2]int{1, 5}), workers: nil,
			wantOK: false,
		},
		{
			name:  "round-robin takes the oldest task",
			sched: &RoundRobin{},
			// task b has the higher priority but a was submitted first
			pending: tasks([2]int{1, 0}, [2]int{2, 9}), workers: workers(0, 0),
			wantTask: "a-task", wantWorker: "1", wantOK: true,
		},
		{
			name:  "round-robin ignores load",
			sched: &RoundRobin{},
			// worker 1 is buried, round-robin sends to it anyway
			pending: tasks([2]int{1, 0}), workers: workers(99, 0),
			wantTask: "a-task", wantWorker: "1", wantOK: true,
		},
		{
			name:     "priority takes the most urgent task",
			sched:    &Priority{},
			pending:  tasks([2]int{1, 1}, [2]int{2, 9}, [2]int{3, 4}),
			workers:  workers(0, 0),
			wantTask: "b-task", wantWorker: "1", wantOK: true,
		},
		{
			name:    "priority breaks ties by submission order",
			sched:   &Priority{},
			pending: tasks([2]int{1, 7}, [2]int{2, 7}), workers: workers(0, 0),
			wantTask: "a-task", wantWorker: "1", wantOK: true,
		},
		{
			name:    "least-loaded picks the emptiest worker",
			sched:   &LeastLoaded{},
			pending: tasks([2]int{1, 0}), workers: workers(4, 1, 7),
			wantTask: "a-task", wantWorker: "2", wantOK: true,
		},
		{
			name:    "least-loaded breaks ties by worker id",
			sched:   &LeastLoaded{},
			pending: tasks([2]int{1, 0}), workers: workers(2, 2, 2),
			wantTask: "a-task", wantWorker: "1", wantOK: true,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, ok := c.sched.Select(c.pending, c.workers)
			if ok != c.wantOK {
				t.Fatalf("ok = %v, want %v", ok, c.wantOK)
			}
			if !ok {
				return
			}
			if got.TaskID != c.wantTask || got.WorkerID != c.wantWorker {
				t.Errorf("got (%s -> %s), want (%s -> %s)",
					got.TaskID, got.WorkerID, c.wantTask, c.wantWorker)
			}
		})
	}
}

// TestRoundRobinRotates is the property that distinguishes round-robin from
// the other two: consecutive decisions cycle through every worker.
func TestRoundRobinRotates(t *testing.T) {
	rr := &RoundRobin{}
	ws := workers(0, 0, 0)
	want := []string{"1", "2", "3", "1", "2", "3", "1"}
	for i, w := range want {
		d, ok := rr.Select(tasks([2]int{1, 0}), ws)
		if !ok {
			t.Fatalf("decision %d: not ok", i)
		}
		if d.WorkerID != w {
			t.Errorf("decision %d: worker = %s, want %s", i, d.WorkerID, w)
		}
	}
}

// TestLeastLoadedFollowsLoad shows the load, not the rotation, drives the choice.
func TestLeastLoadedFollowsLoad(t *testing.T) {
	ll := &LeastLoaded{}
	ws := []Worker{
		{ID: "1", Load: 3, Capacity: 100},
		{ID: "2", Load: 3, Capacity: 100},
		{ID: "3", Load: 3, Capacity: 100},
	}
	for i := 0; i < 3; i++ { // load never changes, so the choice never changes
		d, _ := ll.Select(tasks([2]int{1, 0}), ws)
		if d.WorkerID != "1" {
			t.Fatalf("decision %d: worker = %s, want 1", i, d.WorkerID)
		}
	}
	ws[0].Load = 10
	if d, _ := ll.Select(tasks([2]int{1, 0}), ws); d.WorkerID != "2" {
		t.Errorf("after worker 1 fills up: worker = %s, want 2", d.WorkerID)
	}
}

// TestNoWorkerHasRoom is the backpressure rule: when every worker is at
// capacity, no algorithm invents a decision, and round-robin does not burn a
// turn of its rotation on the attempt.
func TestNoWorkerHasRoom(t *testing.T) {
	for _, s := range []Scheduler{&RoundRobin{}, &Priority{}, &LeastLoaded{}} {
		if _, ok := s.Select(tasks([2]int{1, 5}), full(3)); ok {
			t.Errorf("%s dispatched to a saturated pool", s.Name())
		}
	}

	rr := &RoundRobin{}
	for i := 0; i < 5; i++ {
		rr.Select(tasks([2]int{1, 0}), full(3)) // all refused
	}
	d, ok := rr.Select(tasks([2]int{1, 0}), workers(0, 0, 0))
	if !ok || d.WorkerID != "1" {
		t.Errorf("after refusals the rotation resumed at %v (ok=%v), want worker 1", d.WorkerID, ok)
	}
}

// TestLeastLoadedSkipsFullWorkers shows least-loaded, unlike round-robin,
// routes around a saturated worker instead of waiting for it.
func TestLeastLoadedSkipsFullWorkers(t *testing.T) {
	ws := []Worker{
		{ID: "1", Load: 2, Capacity: 2}, // full
		{ID: "2", Load: 1, Capacity: 2},
	}
	d, ok := (&LeastLoaded{}).Select(tasks([2]int{1, 0}), ws)
	if !ok || d.WorkerID != "2" {
		t.Errorf("got %v (ok=%v), want worker 2", d.WorkerID, ok)
	}
}

func TestNewUnknownAlgorithm(t *testing.T) {
	for _, name := range Names() {
		if s, err := New(name); err != nil || s.Name() != name {
			t.Errorf("New(%q) = %v, %v", name, s, err)
		}
	}
	if _, err := New("random"); err == nil {
		t.Error("New(\"random\") should fail")
	}
}

func TestPlanFillsEveryFreeSlot(t *testing.T) {
	pool := []Worker{{ID: "1", Load: 1, Capacity: 2}, {ID: "2", Load: 0, Capacity: 2}}
	pending := tasks([2]int{1, 0}, [2]int{2, 0}, [2]int{3, 9}, [2]int{4, 0}, [2]int{5, 0})

	got := Plan(&LeastLoaded{}, pending, pool)
	want := []Decision{{"a-task", "2"}, {"b-task", "1"}, {"c-task", "2"}}
	if len(got) != len(want) {
		t.Fatalf("Plan = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("decision %d = %v, want %v", i, got[i], want[i])
		}
	}
	if pool[0].Load != 1 || len(pending) != 5 {
		t.Error("Plan must not modify its arguments")
	}

	// Priority takes the urgent task first, then waits on the full worker
	// at the head of its rotation rather than skipping it.
	got = Plan(&Priority{}, pending, pool)
	if len(got) != 2 || got[0].TaskID != "c-task" {
		t.Errorf("Plan(priority) = %v; want c-task first and a stop at the full worker", got)
	}
}
