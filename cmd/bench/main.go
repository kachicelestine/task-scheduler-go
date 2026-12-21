// Command bench compares the three scheduling algorithms against a running
// cluster: throughput, latency, fairness across workers, and how much sooner
// urgent work finishes. (For the protocol's own throughput and latency, see
// cmd/loadtest.)
//
// It submits a fixed batch of tasks, waits for every one of them to reach a
// terminal state, and then reconstructs the measurements from the coordinator's
// own record of what happened. Nothing is sampled while the run is in flight:
// polling races the 25 ms dispatch loop and would measure the harness rather
// than the scheduler.
//
// Usage:
//
//	bench [-addr http://localhost:8080] [-n 60] [-algo all|roundrobin|priority|leastloaded]
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"sort"
	"time"
)

// task mirrors the fields of the coordinator's task JSON that the metrics need.
type task struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Priority  int       `json:"priority"`
	State     string    `json:"state"`
	WorkerID  string    `json:"worker_id"`
	Algorithm string    `json:"algorithm"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

func (t task) terminal() bool { return t.State == "COMPLETED" || t.State == "FAILED" }

// result is one algorithm's measured behaviour over one batch.
type result struct {
	Algorithm  string
	Tasks      int
	Wall       time.Duration
	Throughput float64
	MeanMS     float64
	P95MS      float64
	Fairness   float64
	PerWorker  map[string]int
	HighPrioMS float64
	LowPrioMS  float64
}

func main() {
	addr := flag.String("addr", "http://localhost:8080", "coordinator base URL")
	n := flag.Int("n", 60, "tasks per batch")
	algo := flag.String("algo", "all", "algorithm to measure, or all")
	flag.Parse()

	if err := ping(*addr); err != nil {
		fmt.Fprintf(os.Stderr, "\n  Cannot reach a coordinator at %s\n"+
			"  Start one first:  go run ./cmd/coordinator\n\n", *addr)
		os.Exit(1)
	}

	algos := []string{"roundrobin", "priority", "leastloaded"}
	if *algo != "all" {
		algos = []string{*algo}
	}

	var results []result
	for _, a := range algos {
		r, err := measure(*addr, a, *n)
		if err != nil {
			log.Fatalf("measure %s: %v", a, err)
		}
		results = append(results, r)
		report(r)
	}
	if len(results) > 1 {
		summary(results)
	}
}

func ping(addr string) error {
	resp, err := http.Get(addr + "/healthz")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("healthz returned %s", resp.Status)
	}
	return nil
}

// measure runs one batch under one algorithm and returns its metrics.
func measure(addr, algo string, n int) (result, error) {
	if err := setAlgorithm(addr, algo); err != nil {
		return result{}, err
	}
	// The algorithm is cluster-wide; the leader picks a change up when it
	// next renews its lease, every third of a lease (a second, by default).
	time.Sleep(1500 * time.Millisecond)

	// Wait for the system to go completely quiet before starting. Without
	// this a batch inherits the previous batch's backlog and measures the
	// queue it was handed rather than the policy under test -- which is
	// enough to reverse the apparent ranking of the algorithms.
	if err := waitQuiet(addr); err != nil {
		return result{}, err
	}

	before, err := listTasks(addr)
	if err != nil {
		return result{}, err
	}
	seen := make(map[string]bool, len(before))
	for _, t := range before {
		seen[t.ID] = true
	}

	fmt.Printf("\n[%s] submitting %d tasks...\n", algo, n)
	start := time.Now()

	// A quarter of the batch is high priority, so the priority algorithm has
	// something to reorder and the mixed-criticality figure is measurable.
	for i := 0; i < n; i++ {
		p := 0
		if i%4 == 0 {
			p = 9
		}
		if err := submit(addr, fmt.Sprintf("%s-%03d", algo, i), p); err != nil {
			return result{}, err
		}
	}

	batch, err := waitForBatch(addr, seen, n)
	if err != nil {
		return result{}, err
	}
	wall := time.Since(start)

	return metrics(algo, batch, wall), nil
}

// waitQuiet blocks until no task is pending, dispatched or running, so each
// batch starts from an idle pool and measures only its own work.
func waitQuiet(addr string) error {
	deadline := time.Now().Add(5 * time.Minute)
	stable := 0
	for {
		busy, err := inFlight(addr)
		if err != nil {
			return err
		}
		if busy == 0 {
			// Require several consecutive quiet polls: the dispatch loop
			// ticks every 25 ms and a task can be claimed between two reads.
			stable++
			if stable >= 4 {
				time.Sleep(300 * time.Millisecond)
				return nil
			}
		} else {
			stable = 0
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("system did not go quiet: %d tasks still in flight", busy)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

func setAlgorithm(addr, algo string) error {
	body, _ := json.Marshal(map[string]string{"algorithm": algo})
	resp, err := http.Post(addr+"/algorithm", "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("set algorithm %s: %s", algo, resp.Status)
	}
	return nil
}

func submit(addr, name string, priority int) error {
	body, _ := json.Marshal(map[string]any{
		"name":     name,
		"payload":  "benchmark payload",
		"priority": priority,
	})
	resp, err := http.Post(addr+"/tasks", "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusCreated {
		return fmt.Errorf("submit %s: %s", name, resp.Status)
	}
	return nil
}

// inFlight counts the tasks not yet finished, across the whole store.
func inFlight(addr string) (int, error) {
	resp, err := http.Get(addr + "/stats")
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	var s map[string]int
	if err := json.NewDecoder(resp.Body).Decode(&s); err != nil {
		return 0, err
	}
	return s["PENDING"] + s["DISPATCHED"] + s["RUNNING"], nil
}

func listTasks(addr string) ([]task, error) {
	resp, err := http.Get(addr + "/tasks?limit=10000")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var out []task
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return out, nil
}

// waitForBatch blocks until every task submitted by this run is terminal.
func waitForBatch(addr string, before map[string]bool, want int) ([]task, error) {
	deadline := time.Now().Add(5 * time.Minute)
	for {
		all, err := listTasks(addr)
		if err != nil {
			return nil, err
		}
		var batch []task
		done := 0
		for _, t := range all {
			if before[t.ID] {
				continue
			}
			batch = append(batch, t)
			if t.terminal() {
				done++
			}
		}
		if len(batch) >= want && done == len(batch) {
			return batch, nil
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("timed out with %d/%d terminal", done, len(batch))
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// metrics reconstructs the reported figures from the finished batch.
func metrics(algo string, batch []task, wall time.Duration) result {
	r := result{
		Algorithm: algo,
		Tasks:     len(batch),
		Wall:      wall,
		PerWorker: map[string]int{},
	}

	lat := make([]float64, 0, len(batch))
	var hi, lo []float64
	for _, t := range batch {
		ms := float64(t.UpdatedAt.Sub(t.CreatedAt).Microseconds()) / 1000
		lat = append(lat, ms)
		if t.Priority >= 9 {
			hi = append(hi, ms)
		} else {
			lo = append(lo, ms)
		}
		if t.WorkerID != "" {
			r.PerWorker[t.WorkerID]++
		}
	}

	sort.Float64s(lat)
	r.Throughput = float64(len(batch)) / wall.Seconds()
	r.MeanMS = mean(lat)
	if len(lat) > 0 {
		r.P95MS = lat[int(math.Min(float64(len(lat)-1), math.Floor(0.95*float64(len(lat)))))]
	}
	r.HighPrioMS = mean(hi)
	r.LowPrioMS = mean(lo)

	// Jain's fairness index over per-worker completed counts.
	counts := make([]float64, 0, len(r.PerWorker))
	for _, c := range r.PerWorker {
		counts = append(counts, float64(c))
	}
	r.Fairness = jain(counts)
	return r
}

func mean(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	var s float64
	for _, x := range xs {
		s += x
	}
	return s / float64(len(xs))
}

// jain returns Jain's fairness index: (sum x)^2 / (n * sum x^2). It is 1 for a
// perfectly even split and falls towards 1/n as the split skews.
func jain(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	var sum, sumSq float64
	for _, x := range xs {
		sum += x
		sumSq += x * x
	}
	if sumSq == 0 {
		return 0
	}
	return (sum * sum) / (float64(len(xs)) * sumSq)
}

func report(r result) {
	fmt.Printf("  tasks completed      %d in %s\n", r.Tasks, r.Wall.Round(time.Millisecond))
	fmt.Printf("  throughput           %.2f tasks/s\n", r.Throughput)
	fmt.Printf("  mean latency         %.0f ms\n", r.MeanMS)
	fmt.Printf("  95th percentile      %.0f ms\n", r.P95MS)
	fmt.Printf("  Jain fairness index  %.3f\n", r.Fairness)
	fmt.Printf("  high-priority mean   %.0f ms\n", r.HighPrioMS)
	fmt.Printf("  low-priority mean    %.0f ms\n", r.LowPrioMS)

	ids := make([]string, 0, len(r.PerWorker))
	for id := range r.PerWorker {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	fmt.Print("  per-worker           ")
	for _, id := range ids {
		fmt.Printf("%s=%d  ", id, r.PerWorker[id])
	}
	fmt.Println()
}

func summary(rs []result) {
	fmt.Println("\n=== comparative summary ===")
	fmt.Printf("%-14s %10s %10s %10s %10s %10s %10s\n",
		"metric", "roundrobin", "priority", "leastloaded", "", "", "")
	row := func(label string, f func(result) string) {
		fmt.Printf("%-14s", label)
		for _, r := range rs {
			fmt.Printf(" %10s", f(r))
		}
		fmt.Println()
	}
	row("throughput", func(r result) string { return fmt.Sprintf("%.2f", r.Throughput) })
	row("mean ms", func(r result) string { return fmt.Sprintf("%.0f", r.MeanMS) })
	row("p95 ms", func(r result) string { return fmt.Sprintf("%.0f", r.P95MS) })
	row("fairness", func(r result) string { return fmt.Sprintf("%.3f", r.Fairness) })
	row("high-prio ms", func(r result) string { return fmt.Sprintf("%.0f", r.HighPrioMS) })
	row("low-prio ms", func(r result) string { return fmt.Sprintf("%.0f", r.LowPrioMS) })
}
