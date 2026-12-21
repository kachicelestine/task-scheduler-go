package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/kachicelestine/task-scheduler-go/internal/scheduler"
	"github.com/kachicelestine/task-scheduler-go/internal/store"
	"github.com/kachicelestine/task-scheduler-go/internal/task"
	"github.com/kachicelestine/task-scheduler-go/internal/worker"
)

// newTestServer starts a real coordinator (store + pool + API) on a test port.
func newTestServer(t *testing.T, algo string, workers int) *httptest.Server {
	t.Helper()
	sched, err := scheduler.New(algo)
	if err != nil {
		t.Fatal(err)
	}
	st := store.NewMemory()
	pool := worker.NewPool(st, sched, workers)
	if err := pool.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(New(st, pool, Options{}).Handler())
	t.Cleanup(func() { srv.Close(); pool.Stop() })
	return srv
}

func post(t *testing.T, url string, body any) (*http.Response, map[string]any) {
	t.Helper()
	raw, _ := json.Marshal(body)
	res, err := http.Post(url, "application/json", bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var out map[string]any
	json.NewDecoder(res.Body).Decode(&out)
	return res, out
}

func get(t *testing.T, url string) (*http.Response, map[string]any) {
	t.Helper()
	res, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var out map[string]any
	json.NewDecoder(res.Body).Decode(&out)
	return res, out
}

// TestTaskLifecycle is the end-to-end proof: a task submitted over REST
// reaches COMPLETED on a worker, and its result is retrievable.
func TestTaskLifecycle(t *testing.T) {
	srv := newTestServer(t, scheduler.RoundRobinName, 2)

	res, created := post(t, srv.URL+"/tasks",
		map[string]any{"name": "lifecycle", "payload": "hello", "priority": 1})
	if res.StatusCode != http.StatusCreated {
		t.Fatalf("POST /tasks = %d, want 201", res.StatusCode)
	}
	id, _ := created["id"].(string)
	if id == "" {
		t.Fatal("POST /tasks did not return an id")
	}
	if created["state"] != string(task.StatePending) {
		t.Errorf("new task state = %v, want PENDING", created["state"])
	}

	// While it is in flight, the result endpoint must refuse to invent one.
	if res, _ := get(t, srv.URL+"/tasks/"+id+"/result"); res.StatusCode == http.StatusOK {
		t.Error("GET /result returned 200 before the task finished")
	}

	seen := map[string]bool{}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		_, status := get(t, srv.URL+"/tasks/"+id+"/status")
		state, _ := status["state"].(string)
		seen[state] = true
		if state == string(task.StateCompleted) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	if !seen[string(task.StateCompleted)] {
		t.Fatalf("task never completed; states seen: %v", seen)
	}

	res, result := get(t, srv.URL+"/tasks/"+id+"/result")
	if res.StatusCode != http.StatusOK {
		t.Fatalf("GET /result = %d, want 200", res.StatusCode)
	}
	if result["result"] == "" || result["result"] == nil {
		t.Errorf("completed task has no result: %+v", result)
	}
}

func TestFailedTaskReportsError(t *testing.T) {
	srv := newTestServer(t, scheduler.RoundRobinName, 1)
	_, created := post(t, srv.URL+"/tasks",
		map[string]any{"name": "doomed", "payload": "fail please"})
	id := created["id"].(string)

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		res, result := get(t, srv.URL+"/tasks/"+id+"/result")
		if res.StatusCode == http.StatusOK {
			if result["state"] != string(task.StateFailed) {
				t.Fatalf("state = %v, want FAILED", result["state"])
			}
			if result["error"] == nil || result["error"] == "" {
				t.Error("FAILED task must carry an error message")
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("task never reached a terminal state")
}

func TestEndpointErrors(t *testing.T) {
	srv := newTestServer(t, scheduler.RoundRobinName, 1)

	cases := []struct {
		name, method, path string
		body               any
		want               int
	}{
		{"missing task status", "GET", "/tasks/task-999999/status", nil, 404},
		{"missing task result", "GET", "/tasks/task-999999/result", nil, 404},
		{"delete missing task", "DELETE", "/tasks/task-999999", nil, 404},
		{"submit without a name", "POST", "/tasks", map[string]any{"payload": "x"}, 400},
		{"unknown endpoint", "GET", "/nope", nil, 404},
		{"bad algorithm", "POST", "/algorithm", map[string]any{"algorithm": "psychic"}, 400},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			raw, _ := json.Marshal(c.body)
			req, _ := http.NewRequest(c.method, srv.URL+c.path, bytes.NewReader(raw))
			req.Header.Set("Content-Type", "application/json")
			res, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			if res.StatusCode != c.want {
				t.Errorf("%s %s = %d, want %d", c.method, c.path, res.StatusCode, c.want)
			}
		})
	}
}

func TestDeleteRemovesTask(t *testing.T) {
	srv := newTestServer(t, scheduler.RoundRobinName, 1)
	_, created := post(t, srv.URL+"/tasks", map[string]any{"name": "temporary"})
	id := created["id"].(string)

	req, _ := http.NewRequest(http.MethodDelete, srv.URL+"/tasks/"+id, nil)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE = %d, want 204", res.StatusCode)
	}
	if res, _ := get(t, srv.URL+"/tasks/"+id+"/status"); res.StatusCode != http.StatusNotFound {
		t.Errorf("status after delete = %d, want 404", res.StatusCode)
	}
}

// TestAlgorithmSwitching proves the three algorithms are wired up and
// selectable at runtime, as the specification requires.
func TestAlgorithmSwitching(t *testing.T) {
	srv := newTestServer(t, scheduler.RoundRobinName, 2)

	_, cfg := get(t, srv.URL+"/algorithm")
	if cfg["algorithm"] != scheduler.RoundRobinName {
		t.Fatalf("starting algorithm = %v, want %s", cfg["algorithm"], scheduler.RoundRobinName)
	}

	for _, name := range scheduler.Names() {
		if res, out := post(t, srv.URL+"/algorithm", map[string]any{"algorithm": name}); res.StatusCode != 200 || out["algorithm"] != name {
			t.Errorf("switch to %s = %d %v", name, res.StatusCode, out)
		}
	}
}

// TestRoundRobinSpreadsWork checks the end-to-end effect of the algorithm:
// with round-robin, an even batch lands evenly across the pool.
func TestRoundRobinSpreadsWork(t *testing.T) {
	srv := newTestServer(t, scheduler.RoundRobinName, 3)
	for i := 0; i < 9; i++ {
		post(t, srv.URL+"/tasks", map[string]any{"name": "batch", "payload": "x"})
	}

	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		res, err := http.Get(srv.URL + "/tasks")
		if err != nil {
			t.Fatal(err)
		}
		var tasks []task.Task
		json.NewDecoder(res.Body).Decode(&tasks)
		res.Body.Close()

		byWorker := map[string]int{}
		done := 0
		for _, tk := range tasks {
			if tk.State.Terminal() {
				done++
				byWorker[tk.WorkerID]++
			}
		}
		if done == 9 {
			for _, w := range []string{"worker-1", "worker-2", "worker-3"} {
				if byWorker[w] != 3 {
					t.Errorf("%s ran %d of 9 tasks, want 3 (round-robin)", w, byWorker[w])
				}
			}
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("batch never finished")
}
