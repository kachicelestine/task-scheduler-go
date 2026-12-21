// Command loadtest measures throughput and latency against PostgreSQL.
//
// For each worker count it creates a fresh schema, starts a coordinator and
// that many workers in this process, submits a batch of tasks from several
// goroutines at once, waits for all of them to finish, and reads the timings
// back from the tasks table: created_at, started_at and finished_at are
// stamped by the database, so the figures are measured from one clock and
// include every round trip the protocol makes.
//
//	loadtest -dsn postgres://... [-workers 1,2,4,8] [-capacity 4] [-tasks 2000] [-payload sleep:0] [-repeat 3]
//
// With -repeat, each row is the median of that many runs by throughput, and
// the range column shows the slowest and fastest. commits/task counts the
// transactions on each task's own path (submit, dispatch, claim, outcome; the
// middle two are shared by a batch), read from the event ledger. Heartbeats
// and reaping are periodic, not per task, and are not included.
//
// In-process workers make the same database calls as separate ones (there
// is no other channel between a worker and the coordinator), and each has
// its own connection pool and listener, as a separate process would; so
// this measures the protocol without the noise of process start-up.
package main

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/kachicelestine/task-scheduler-go/internal/coordinator"
	"github.com/kachicelestine/task-scheduler-go/internal/store"
	"github.com/kachicelestine/task-scheduler-go/internal/worker"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "loadtest:", err)
		os.Exit(1)
	}
}

type result struct {
	workers    int
	tasks      int
	wall       time.Duration
	throughput float64
	wait       [3]time.Duration // queue wait p50, p95, p99: created → started
	total      [3]time.Duration // end to end p50, p95, p99: created → finished
	commits    float64          // transactions per task on the task's own path
}

func run() error {
	dsn := flag.String("dsn", os.Getenv("DATABASE_URL"), "PostgreSQL server (each run uses a fresh schema, dropped afterwards)")
	counts := flag.String("workers", "1,2,4,8", "worker counts to measure")
	capacity := flag.Int("capacity", 4, "attempts each worker runs at once")
	n := flag.Int("tasks", 2000, "tasks per run")
	payload := flag.String("payload", "sleep:0", "task payload (see worker.Simulate)")
	submitters := flag.Int("submitters", 8, "goroutines submitting at once")
	tick := flag.Duration("tick", coordinator.DefaultTick, "dispatch interval")
	poll := flag.Duration("poll", worker.DefaultPoll, "worker poll interval")
	wake := flag.Bool("wake", true, "use LISTEN/NOTIFY wake-ups (false: polling only)")
	rate := flag.Float64("rate", 0, "submissions per second (0: as fast as possible, which measures saturation)")
	repeat := flag.Int("repeat", 1, "runs per worker count; the median run by throughput is reported")
	flag.Parse()
	if *dsn == "" {
		return fmt.Errorf("-dsn (or DATABASE_URL) is required")
	}
	if *repeat < 1 {
		return fmt.Errorf("-repeat must be at least 1")
	}

	mode := "LISTEN/NOTIFY wake-ups, polling as backstop"
	if !*wake {
		mode = "polling only"
	}
	arrival := "submitted as fast as possible"
	if *rate > 0 {
		arrival = fmt.Sprintf("submitted at %.0f/s", *rate)
	}
	durability := "durable commits"
	if strings.Contains(*dsn, "synchronous_commit=off") {
		durability = "synchronous_commit=off"
	}
	// Saturation runs are ranked by throughput; fixed-rate runs all have the
	// same throughput, so they are ranked by their tail latency instead.
	key := func(r result) float64 { return r.throughput }
	keyName, rangeOf := "throughput", func(r result) string { return fmt.Sprintf("%.0f", r.throughput) }
	if *rate > 0 {
		key = func(r result) float64 { return float64(r.total[2]) }
		keyName, rangeOf = "end-to-end p99", func(r result) string { return ms(r.total[2]) }
	}
	runs := ""
	if *repeat > 1 {
		runs = fmt.Sprintf("; median of %d runs by %s, range across runs", *repeat, keyName)
	}
	fmt.Printf("payload %s, %d tasks per run %s, capacity %d per worker, %s, %s%s\n\n",
		*payload, *n, arrival, *capacity, mode, durability, runs)
	fmt.Println("| workers | slots | tasks/s | range | commits/task | wait p50 | wait p95 | wait p99 | end-to-end p50 | p95 | p99 |")
	fmt.Println("|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|")
	for _, field := range strings.Split(*counts, ",") {
		w, err := strconv.Atoi(strings.TrimSpace(field))
		if err != nil || w < 1 {
			return fmt.Errorf("bad worker count %q", field)
		}
		rs := make([]result, 0, *repeat)
		for range *repeat {
			r, err := measure(*dsn, w, *capacity, *n, *payload, *submitters, *tick, *poll, *wake, *rate)
			if err != nil {
				return err
			}
			rs = append(rs, r)
		}
		slices.SortFunc(rs, func(a, b result) int { return cmp.Compare(key(a), key(b)) })
		r := rs[len(rs)/2]
		fmt.Printf("| %d | %d | %.0f | %s–%s | %.2f | %s | %s | %s | %s | %s | %s |\n",
			r.workers, r.workers**capacity, r.throughput, rangeOf(rs[0]), rangeOf(rs[len(rs)-1]), r.commits,
			ms(r.wait[0]), ms(r.wait[1]), ms(r.wait[2]), ms(r.total[0]), ms(r.total[1]), ms(r.total[2]))
	}
	return nil
}

func ms(d time.Duration) string { return fmt.Sprintf("%.0f ms", float64(d.Microseconds())/1000) }

// pollingOnly hides the store's Waker, so coordinator and workers poll.
type pollingOnly struct{ store.Store }

func measure(base string, workers, capacity, n int, payload string, submitters int, tick, poll time.Duration, wake bool, rate float64) (result, error) {
	ctx := context.Background()
	dsn, drop, err := freshSchema(ctx, base)
	if err != nil {
		return result{}, err
	}
	defer drop()

	// Each worker gets a store of its own, and so a connection pool and a
	// listener of its own, as a separate process would. The coordinator's
	// store also takes the submissions, as its API would.
	var stores []*store.Postgres
	defer func() {
		for _, s := range stores {
			s.Close()
		}
	}()
	open := func() (store.Store, error) {
		pg, err := store.OpenPostgres(ctx, dsn)
		if err != nil {
			return nil, err
		}
		stores = append(stores, pg)
		if !wake {
			return pollingOnly{pg}, nil
		}
		return pg, nil
	}
	st, err := open()
	if err != nil {
		return result{}, err
	}

	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	runCtx, stop := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() { stop(); wg.Wait() }()

	c := coordinator.New(st, coordinator.Config{ID: "bench", Tick: tick, Logger: quiet})
	wg.Go(func() { c.Run(runCtx) })
	for i := range workers {
		wst, err := open()
		if err != nil {
			return result{}, err
		}
		w := worker.New(wst, worker.Config{ID: fmt.Sprintf("w%d", i+1), Capacity: capacity, Poll: poll, Logger: quiet}, worker.Simulate)
		wg.Go(func() { w.Run(runCtx) })
	}
	for c.Status().Role != "leader" {
		time.Sleep(5 * time.Millisecond)
	}

	start := time.Now()
	var sub sync.WaitGroup
	errs := make(chan error, submitters)
	for s := range submitters {
		sub.Go(func() {
			for i := s; i < n; i += submitters {
				if rate > 0 {
					time.Sleep(time.Until(start.Add(time.Duration(float64(i) / rate * float64(time.Second)))))
				}
				if _, err := st.Create(ctx, store.NewTask{Name: "bench", Payload: payload}); err != nil {
					errs <- err
					return
				}
			}
		})
	}
	sub.Wait()
	close(errs)
	if err := <-errs; err != nil {
		return result{}, fmt.Errorf("submit: %w", err)
	}

	for {
		counts, err := st.Counts(ctx)
		if err != nil {
			return result{}, err
		}
		if counts["COMPLETED"]+counts["FAILED"] == n {
			break
		}
		if time.Since(start) > 10*time.Minute {
			return result{}, fmt.Errorf("timed out: %v", counts)
		}
		time.Sleep(20 * time.Millisecond)
	}

	r := result{workers: workers, tasks: n}
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return result{}, err
	}
	defer conn.Close(ctx)
	var wallSec float64
	var q [6]float64
	err = conn.QueryRow(ctx, `SELECT
			extract(epoch FROM max(finished_at) - min(created_at))::float8,
			percentile_cont(0.50) WITHIN GROUP (ORDER BY extract(epoch FROM started_at - created_at))::float8,
			percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM started_at - created_at))::float8,
			percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM started_at - created_at))::float8,
			percentile_cont(0.50) WITHIN GROUP (ORDER BY extract(epoch FROM finished_at - created_at))::float8,
			percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM finished_at - created_at))::float8,
			percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM finished_at - created_at))::float8
		FROM tasks`).Scan(&wallSec, &q[0], &q[1], &q[2], &q[3], &q[4], &q[5])
	if err != nil {
		return result{}, err
	}
	sec := func(f float64) time.Duration { return time.Duration(f * float64(time.Second)) }
	r.wall = sec(wallSec)
	r.throughput = float64(n) / wallSec
	r.wait = [3]time.Duration{sec(q[0]), sec(q[1]), sec(q[2])}
	r.total = [3]time.Duration{sec(q[3]), sec(q[4]), sec(q[5])}

	// Every event a transaction writes carries that transaction's now(), so
	// distinct timestamps count the dispatch and claim transactions. Each
	// task adds one more for its submission and one for its outcome.
	var dispatches, claims int
	err = conn.QueryRow(ctx, `SELECT
			(SELECT count(DISTINCT at) FROM task_events WHERE to_state = 'DISPATCHED'),
			(SELECT count(DISTINCT (worker_id, at)) FROM task_events WHERE to_state = 'RUNNING')`).
		Scan(&dispatches, &claims)
	if err != nil {
		return result{}, err
	}
	r.commits = float64(2*n+dispatches+claims) / float64(n)
	return r, nil
}

// freshSchema creates an empty schema on the server at base and returns a
// DSN that uses it, and a function that drops it.
func freshSchema(ctx context.Context, base string) (string, func(), error) {
	var b [4]byte
	_, _ = rand.Read(b[:])
	schema := "loadtest_" + hex.EncodeToString(b[:])
	conn, err := pgx.Connect(ctx, base)
	if err != nil {
		return "", nil, err
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		return "", nil, err
	}
	drop := func() {
		if c, err := pgx.Connect(context.Background(), base); err == nil {
			c.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
			c.Close(context.Background())
		}
	}
	u, err := url.Parse(base)
	if err != nil {
		drop()
		return "", nil, err
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	return u.String(), drop, nil
}
