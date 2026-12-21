package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/kachicelestine/task-scheduler-go/internal/coordinator"
	"github.com/kachicelestine/task-scheduler-go/internal/store"
	"github.com/kachicelestine/task-scheduler-go/internal/task"
	"github.com/kachicelestine/task-scheduler-go/internal/worker"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// fast is a backoff short enough that retries happen within a test.
var fast = store.Retry{Base: time.Millisecond, Cap: 5 * time.Millisecond}

// newCluster starts a coordinator and two workers on a memory store, with
// timings scaled down so that a test finishes in well under a second, and
// serves the API over them.
func newCluster(t *testing.T) string {
	t.Helper()
	st := store.NewMemory()
	ctx, cancel := context.WithCancel(context.Background())

	coord := coordinator.New(st, coordinator.Config{
		ID: "coord-test", LeaseTTL: time.Second, Tick: 5 * time.Millisecond,
		ReapEvery: 20 * time.Millisecond, Retry: fast, Logger: quiet,
	})
	done := make(chan struct{}, 3)
	go func() { coord.Run(ctx); done <- struct{}{} }()
	for _, id := range []string{"w1", "w2"} {
		w := worker.New(st, worker.Config{
			ID: id, Poll: 5 * time.Millisecond, Heartbeat: 50 * time.Millisecond,
			LeaseTTL: time.Second, Drain: 50 * time.Millisecond, Retry: fast, Logger: quiet,
		}, worker.Simulate)
		go func() { w.Run(ctx); done <- struct{}{} }()
	}

	srv := httptest.NewServer(New(st, Options{Self: coord.Status, Logger: quiet}).Handler())
	t.Cleanup(func() {
		srv.Close()
		cancel()
		for range 3 {
			<-done
		}
	})
	return srv.URL
}

func call(t *testing.T, method, url string, body any) (int, map[string]any) {
	t.Helper()
	var r io.Reader
	switch b := body.(type) {
	case nil:
	case string:
		r = strings.NewReader(b)
	default:
		raw, _ := json.Marshal(b)
		r = bytes.NewReader(raw)
	}
	req, _ := http.NewRequest(method, url, r)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(res.Body).Decode(&out)
	return res.StatusCode, out
}

func list(t *testing.T, url string) []map[string]any {
	t.Helper()
	res, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var out []map[string]any
	if err := json.NewDecoder(res.Body).Decode(&out); err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	return out
}

func submit(t *testing.T, base string, body map[string]any) string {
	t.Helper()
	code, created := call(t, "POST", base+"/tasks", body)
	if code != http.StatusCreated {
		t.Fatalf("POST /tasks = %d %v, want 201", code, created)
	}
	return created["id"].(string)
}

// await polls /result until the task finishes.
func await(t *testing.T, base, id string) map[string]any {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if code, out := call(t, "GET", base+"/tasks/"+id+"/result", nil); code == http.StatusOK {
			return out
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("%s did not finish", id)
	return nil
}

func TestTaskLifecycle(t *testing.T) {
	base := newCluster(t)
	id := submit(t, base, map[string]any{"name": "lifecycle", "payload": "sleep:20", "priority": 1})

	if code, out := call(t, "GET", base+"/tasks/"+id+"/status", nil); code != http.StatusOK || out["max_attempts"] != float64(3) {
		t.Errorf("GET /status = %d %v; want 200 with the default max_attempts", code, out)
	}
	out := await(t, base, id)
	if out["state"] != string(task.StateCompleted) || out["attempts"] != float64(1) || out["result"] == "" {
		t.Errorf("result = %v; want COMPLETED on the first attempt", out)
	}

	events := list(t, base+"/tasks/"+id+"/events")
	var path []string
	for _, e := range events {
		path = append(path, e["to_state"].(string))
	}
	if strings.Join(path, ">") != "PENDING>DISPATCHED>RUNNING>COMPLETED" {
		t.Errorf("events = %v", path)
	}
}

func TestTransientFailureIsRetried(t *testing.T) {
	base := newCluster(t)
	id := submit(t, base, map[string]any{"name": "flaky", "payload": "flaky:2:5"})

	out := await(t, base, id)
	if out["state"] != string(task.StateCompleted) || out["attempts"] != float64(3) {
		t.Errorf("result = %v; want COMPLETED on attempt 3 after two transient faults", out)
	}
	_, status := call(t, "GET", base+"/tasks/"+id+"/status", nil)
	if !strings.Contains(status["last_error"].(string), "transient fault") {
		t.Errorf("last_error = %q; the earlier failures should be kept", status["last_error"])
	}
}

func TestPoisonTaskIsDeadLetteredAndCanBeRetried(t *testing.T) {
	base := newCluster(t)
	id := submit(t, base, map[string]any{"name": "poison", "payload": "fail:5", "max_attempts": 2})

	out := await(t, base, id)
	if out["state"] != string(task.StateFailed) || out["attempts"] != float64(2) || out["error"] != "payload rejected" {
		t.Errorf("result = %v; want FAILED after 2 attempts", out)
	}
	if dl := list(t, base+"/dead-letters"); len(dl) != 1 || dl[0]["id"] != id {
		t.Errorf("/dead-letters = %v, want just %s", dl, id)
	}

	code, again := call(t, "POST", base+"/tasks/"+id+"/retry", nil)
	if code != http.StatusOK || again["state"] != string(task.StatePending) || again["attempts"] != float64(0) {
		t.Errorf("POST /retry = %d %v; want 200 and PENDING with attempts reset", code, again)
	}
	if out := await(t, base, id); out["state"] != string(task.StateFailed) {
		t.Errorf("after retry: %v; a poison task fails again", out)
	}
}

func TestRejectsBadRequests(t *testing.T) {
	base := newCluster(t)
	pending := submit(t, base, map[string]any{"name": "slow", "payload": "sleep:5000"})

	for _, c := range []struct {
		method, path string
		body         any
		want         int
	}{
		{"POST", "/tasks", map[string]any{"payload": "no name"}, 400},
		{"POST", "/tasks", map[string]any{"name": "x", "max_attempts": 101}, 400},
		{"POST", "/tasks", map[string]any{"name": "x", "prioritee": 1}, 400},
		{"POST", "/tasks", "not json", 400},
		{"GET", "/tasks?limit=0", nil, 400},
		{"GET", "/tasks/task-999999/status", nil, 404},
		{"GET", "/tasks/task-999999/result", nil, 404},
		{"DELETE", "/tasks/task-999999", nil, 404},
		{"POST", "/tasks/task-999999/retry", nil, 404},
		{"POST", "/tasks/" + pending + "/retry", nil, 409},
		{"GET", "/tasks/" + pending + "/result", nil, 409},
		{"POST", "/algorithm", map[string]any{"algorithm": "random"}, 400},
		{"GET", "/nowhere", nil, 404},
	} {
		if code, out := call(t, c.method, base+c.path, c.body); code != c.want {
			t.Errorf("%s %s = %d %v, want %d", c.method, c.path, code, out, c.want)
		}
	}
}

func TestDeleteWhileRunning(t *testing.T) {
	base := newCluster(t)
	id := submit(t, base, map[string]any{"name": "doomed", "payload": "sleep:200"})

	deadline := time.Now().Add(2 * time.Second)
	for {
		_, s := call(t, "GET", base+"/tasks/"+id+"/status", nil)
		if s["state"] == string(task.StateRunning) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("task never started: %v", s)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if code, _ := call(t, "DELETE", base+"/tasks/"+id, nil); code != http.StatusNoContent {
		t.Fatalf("DELETE = %d, want 204", code)
	}
	time.Sleep(300 * time.Millisecond) // the worker finishes and finds its lease gone

	events := list(t, base+"/tasks/"+id+"/events")
	if last := events[len(events)-1]; last["to_state"] != string(task.StateDeleted) {
		t.Errorf("last event = %v; nothing may be recorded after the delete", last)
	}
}

func TestClusterAlgorithmAndHealth(t *testing.T) {
	base := newCluster(t)

	deadline := time.Now().Add(2 * time.Second)
	for {
		_, c := call(t, "GET", base+"/cluster", nil)
		leader, _ := c["leader"].(map[string]any)
		self, _ := c["self"].(map[string]any)
		if leader["holder"] == "coord-test" && self["role"] == "leader" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("/cluster never reported coord-test leading: %v", c)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if code, h := call(t, "GET", base+"/healthz", nil); code != 200 || h["role"] != "leader" || h["status"] != "ok" {
		t.Errorf("/healthz = %d %v", code, h)
	}

	if _, a := call(t, "GET", base+"/algorithm", nil); a["algorithm"] != "roundrobin" {
		t.Errorf("default algorithm = %v", a["algorithm"])
	}
	if code, _ := call(t, "POST", base+"/algorithm", map[string]any{"algorithm": "leastloaded"}); code != 200 {
		t.Errorf("POST /algorithm = %d", code)
	}
	if _, a := call(t, "GET", base+"/algorithm", nil); a["algorithm"] != "leastloaded" {
		t.Errorf("algorithm after POST = %v", a["algorithm"])
	}

	if ws := list(t, base+"/workers"); len(ws) != 2 || ws[0]["state"] != "ALIVE" {
		t.Errorf("/workers = %v", ws)
	}
}

func TestServesTheDashboard(t *testing.T) {
	base := newCluster(t)
	res, err := http.Get(base + "/")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(res.Body)
	if res.StatusCode != 200 || !strings.Contains(string(body), "<html") {
		t.Errorf("GET / = %d, %d bytes", res.StatusCode, len(body))
	}
}
