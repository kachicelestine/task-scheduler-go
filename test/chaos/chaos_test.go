//go:build linux || darwin

// Package chaos runs the real binaries as separate processes against one
// PostgreSQL database, does its best to break them while they work, and then
// checks from the database that nothing it promised was broken.
//
// What it does to them, at random, for the length of the run:
//
//	kill -9 a worker            a crash; it restarts, under the same ID or a new one
//	kill -TERM a worker         a clean shutdown; it drains, hands work back, restarts
//	kill -STOP a worker, 1.5s   a pause past its leases; when it wakes, its work has
//	                            been run elsewhere and its outcomes must be refused
//	kill -9 the leader          a coordinator crash; a follower must take over
//	kill -STOP the leader, 2s   a pause past its lease; when it wakes it still thinks
//	                            it leads, and the store must refuse it
//
// What it checks afterwards, from the database alone:
//
//   - every task reached the state its payload calls for
//   - every task's history is one unbroken path through the state machine,
//     with exactly one outcome recorded
//   - every outcome was recorded under the fence of the dispatch it belongs to
//   - leadership terms never overlapped, and every scheduling write fell
//     inside the term that made it
//
// It is slow and needs a database, so it runs only with CHAOS=1 and
// TEST_DATABASE_URL set:
//
//	CHAOS=1 go test ./test/chaos -v
package chaos

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/kachicelestine/task-scheduler-go/internal/pgtest"
)

const (
	coordinators = 3
	workers      = 4
	tasks        = 800
	chaosFor     = 20 * time.Second
)

func TestChaos(t *testing.T) {
	if os.Getenv("CHAOS") == "" {
		t.Skip("set CHAOS=1 (and TEST_DATABASE_URL) to run the chaos test")
	}
	dsn := pgtest.DSN(t)
	c := newCluster(t, dsn)
	start := time.Now()

	// A little work goes in first; the rest arrives steadily for as long as
	// the chaos lasts, so that every crash and pause lands on workers in the
	// middle of attempts and on an API whose coordinators are dying.
	const upfront = 100
	c.submit(upfront, 0)
	chaosDone := make(chan struct{})
	go func() { c.chaos(chaosFor); close(chaosDone) }()
	c.submit(tasks-upfront, chaosFor*9/10/(tasks-upfront))
	<-chaosDone

	c.healAll()
	c.waitForQuiet(90 * time.Second)
	elapsed := time.Since(start)
	c.stopAll()

	check(t, dsn, c)
	t.Logf("%d tasks in %s through %d actions: %s", tasks, elapsed.Round(time.Millisecond),
		c.actions(), c.tally())
}

// --- the cluster -------------------------------------------------------------

// run is one launch of a process. A restart is a new run.
type run struct {
	cmd  *exec.Cmd
	done chan struct{} // closed when the process has exited
}

func (r *run) alive() bool {
	select {
	case <-r.done:
		return false
	default:
		return true
	}
}

func (r *run) signal(s os.Signal) { _ = r.cmd.Process.Signal(s) }

type proc struct {
	name string
	bin  string
	args []string
	port int  // coordinators only
	cur  *run // guarded by cluster.mu
}

type cluster struct {
	t   *testing.T
	dir string
	dsn string

	mu     sync.Mutex
	coords map[string]*proc
	works  map[string]*proc
	counts map[string]int
	nextW  int
	client *http.Client
}

func newCluster(t *testing.T, dsn string) *cluster {
	t.Helper()
	dir := t.TempDir()
	c := &cluster{t: t, dir: dir, dsn: dsn,
		coords: map[string]*proc{}, works: map[string]*proc{}, counts: map[string]int{},
		client: &http.Client{Timeout: 2 * time.Second}}

	coordBin, workBin := filepath.Join(dir, "coordinator"), filepath.Join(dir, "worker")
	for bin, pkg := range map[string]string{coordBin: "../../cmd/coordinator", workBin: "../../cmd/worker"} {
		out, err := exec.Command("go", "build", "-o", bin, pkg).CombinedOutput()
		if err != nil {
			t.Fatalf("build %s: %v\n%s", pkg, err, out)
		}
	}

	c.mu.Lock()
	for i := 1; i <= coordinators; i++ {
		id := fmt.Sprintf("c%d", i)
		p := &proc{name: id, bin: coordBin, port: freePort(t)}
		p.args = []string{"-store", "postgres", "-dsn", dsn, "-workers", "0", "-id", id,
			"-addr", fmt.Sprintf("127.0.0.1:%d", p.port),
			"-lease", "1s", "-claim-timeout", "1s", "-dead-after", "1s"}
		c.coords[id] = p
		c.launchLocked(p)
	}
	for range workers {
		c.addWorkerLocked(workBin)
	}
	c.mu.Unlock()

	t.Cleanup(c.stopAll)
	c.waitForLeader(10 * time.Second)
	return c
}

func (c *cluster) addWorkerLocked(bin string) {
	c.nextW++
	id := fmt.Sprintf("w%d", c.nextW)
	p := &proc{name: id, bin: bin, args: []string{"-dsn", c.dsn, "-id", id, "-capacity", "4",
		"-heartbeat", "100ms", "-lease", "600ms", "-timeout", "5s", "-drain", "300ms"}}
	c.works[id] = p
	c.launchLocked(p)
}

// launchLocked starts a new run of p. The caller holds c.mu.
func (c *cluster) launchLocked(p *proc) {
	f, err := os.OpenFile(filepath.Join(c.dir, p.name+".log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		c.t.Fatal(err)
	}
	cmd := exec.Command(p.bin, p.args...)
	cmd.Stdout, cmd.Stderr = f, f
	if err := cmd.Start(); err != nil {
		f.Close()
		c.t.Fatal(err)
	}
	r := &run{cmd: cmd, done: make(chan struct{})}
	go func() { cmd.Wait(); f.Close(); close(r.done) }()
	p.cur = r
}

func (c *cluster) relaunch(p *proc) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.launchLocked(p)
}

func (c *cluster) stopAll() {
	c.mu.Lock()
	groups := [][]*run{nil, nil}
	for i, g := range []map[string]*proc{c.works, c.coords} {
		for _, p := range g {
			groups[i] = append(groups[i], p.cur)
		}
	}
	c.mu.Unlock()

	for _, runs := range groups { // workers first, so they can hand work back
		for _, r := range runs {
			if r.alive() {
				r.signal(syscall.SIGCONT)
				r.signal(syscall.SIGTERM)
			}
		}
		for _, r := range runs {
			select {
			case <-r.done:
			case <-time.After(5 * time.Second):
				_ = r.cmd.Process.Kill()
				<-r.done
			}
		}
	}
}

// --- talking to it -----------------------------------------------------------

func (c *cluster) livePorts() []int {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []int
	for _, p := range c.coords {
		if p.cur.alive() {
			out = append(out, p.port)
		}
	}
	return out
}

// do sends a request to some live coordinator, trying others if it fails.
func (c *cluster) do(method, path string, body any, out any) error {
	var last error
	for range 40 {
		ports := c.livePorts()
		if len(ports) == 0 {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		var raw []byte
		if body != nil {
			raw, _ = json.Marshal(body)
		}
		url := fmt.Sprintf("http://127.0.0.1:%d%s", ports[rand.IntN(len(ports))], path)
		req, _ := http.NewRequest(method, url, bytes.NewReader(raw))
		res, err := c.client.Do(req)
		if err == nil {
			if res.StatusCode >= 300 {
				err = fmt.Errorf("%s %s: %s", method, path, res.Status)
			} else if out != nil {
				err = json.NewDecoder(res.Body).Decode(out)
			}
			res.Body.Close()
		}
		if err == nil {
			return nil
		}
		last = err
		time.Sleep(25 * time.Millisecond)
	}
	return last
}

// submit sends n tasks, one every gap: mostly ordinary work, some transient
// faults, and a few poison messages that should end up dead-lettered. A
// request that dies with its coordinator is retried elsewhere, which may
// submit a task twice; the checks are written against what the database
// holds, so that is fine.
func (c *cluster) submit(n int, gap time.Duration) {
	for i := range n {
		payload, max := fmt.Sprintf("sleep:%d", 100+rand.IntN(300)), 10
		switch r := rand.IntN(100); {
		case r < 12:
			payload = "flaky:1:30"
		case r < 20:
			payload = "flaky:2:30"
		case r < 25:
			payload, max = "fail:10", 3
		}
		body := map[string]any{"name": fmt.Sprintf("chaos-%d", i), "payload": payload,
			"priority": rand.IntN(10), "max_attempts": max}
		if err := c.do("POST", "/tasks", body, nil); err != nil {
			c.t.Errorf("submit: %v", err)
		}
		time.Sleep(gap)
	}
}

func (c *cluster) leader() *proc {
	var cl struct {
		Leader struct {
			Holder string `json:"holder"`
		} `json:"leader"`
	}
	if err := c.do("GET", "/cluster", nil, &cl); err != nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.coords[cl.Leader.Holder]
}

func (c *cluster) waitForLeader(d time.Duration) {
	deadline := time.Now().Add(d)
	for c.leader() == nil {
		if time.Now().After(deadline) {
			c.t.Fatal("no coordinator became leader")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (c *cluster) waitForQuiet(d time.Duration) {
	deadline := time.Now().Add(d)
	for {
		var s map[string]int
		if err := c.do("GET", "/stats", nil, &s); err == nil {
			if s["PENDING"]+s["DISPATCHED"]+s["RUNNING"] == 0 && s["COMPLETED"]+s["FAILED"] >= tasks {
				return
			}
			if time.Now().After(deadline) {
				c.t.Fatalf("still unfinished after %s: %v", d, s)
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// --- the chaos ---------------------------------------------------------------

func (c *cluster) chaos(d time.Duration) {
	end := time.Now().Add(d)
	var bg sync.WaitGroup
	for time.Now().Before(end) {
		time.Sleep(time.Duration(300+rand.IntN(400)) * time.Millisecond)
		switch r := rand.IntN(100); {
		case r < 30:
			c.killWorker()
		case r < 45:
			bg.Go(c.stopWorker)
		case r < 65:
			bg.Go(func() { c.pauseWorker(1500 * time.Millisecond) })
		case r < 85:
			bg.Go(c.killLeader)
		default:
			bg.Go(func() { c.pauseLeader(2 * time.Second) })
		}
	}
	bg.Wait()
}

func (c *cluster) record(what string) {
	c.mu.Lock()
	c.counts[what]++
	c.mu.Unlock()
}

// randomWorker picks a live worker, and the run of it that is live.
func (c *cluster) randomWorker() (*proc, *run) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var live []*proc
	for _, p := range c.works {
		if p.cur.alive() {
			live = append(live, p)
		}
	}
	if len(live) == 0 {
		return nil, nil
	}
	p := live[rand.IntN(len(live))]
	return p, p.cur
}

func (c *cluster) killWorker() {
	p, r := c.randomWorker()
	if p == nil {
		return
	}
	_ = r.cmd.Process.Kill()
	<-r.done
	c.record("worker killed")
	c.mu.Lock()
	defer c.mu.Unlock()
	if rand.IntN(2) == 0 {
		c.launchLocked(p) // the same ID: it must not get its old attempts back
	} else {
		delete(c.works, p.name) // a new ID: the old one must be found dead
		c.addWorkerLocked(p.bin)
	}
}

func (c *cluster) stopWorker() {
	p, r := c.randomWorker()
	if p == nil {
		return
	}
	r.signal(syscall.SIGTERM)
	c.record("worker stopped")
	<-r.done
	c.relaunch(p)
}

func (c *cluster) pauseWorker(d time.Duration) {
	_, r := c.randomWorker()
	if r == nil {
		return
	}
	r.signal(syscall.SIGSTOP)
	c.record("worker paused")
	time.Sleep(d)
	r.signal(syscall.SIGCONT)
}

// liveLeader returns the leader and its live run, if there is a leader and
// at least one other coordinator up to take over from it.
func (c *cluster) liveLeader() (*proc, *run) {
	p := c.leader()
	if p == nil || len(c.livePorts()) < 2 {
		return nil, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !p.cur.alive() {
		return nil, nil
	}
	return p, p.cur
}

func (c *cluster) killLeader() {
	p, r := c.liveLeader()
	if p == nil {
		return
	}
	_ = r.cmd.Process.Kill()
	<-r.done
	c.record("leader killed")
	time.Sleep(time.Duration(500+rand.IntN(1000)) * time.Millisecond)
	c.relaunch(p)
}

func (c *cluster) pauseLeader(d time.Duration) {
	_, r := c.liveLeader()
	if r == nil {
		return
	}
	r.signal(syscall.SIGSTOP)
	c.record("leader paused")
	time.Sleep(d)
	r.signal(syscall.SIGCONT)
}

// healAll makes sure nothing is left paused.
func (c *cluster) healAll() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, g := range []map[string]*proc{c.coords, c.works} {
		for _, p := range g {
			if p.cur.alive() {
				p.cur.signal(syscall.SIGCONT)
			}
		}
	}
}

func (c *cluster) actions() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, v := range c.counts {
		n += v
	}
	return n
}

func (c *cluster) tally() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var parts []string
	for _, k := range []string{"worker killed", "worker stopped", "worker paused", "leader killed", "leader paused"} {
		parts = append(parts, fmt.Sprintf("%s %d", k, c.counts[k]))
	}
	return strings.Join(parts, ", ")
}

func freePort(t *testing.T) int {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// --- the verdict -------------------------------------------------------------

func check(t *testing.T, dsn string, c *cluster) {
	ctx := context.Background()
	db, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(ctx)

	scalar := func(q string) int {
		var n int
		if err := db.QueryRow(ctx, q).Scan(&n); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		return n
	}
	none := func(what, q string) {
		t.Helper()
		if n := scalar(q); n != 0 {
			t.Errorf("%s: %d violation(s)", what, n)
		}
	}

	// Outcomes. A poison task ends FAILED; everything else ends COMPLETED,
	// because it was allowed far more attempts than the chaos can use up.
	none("every task finished", `SELECT count(*) FROM tasks WHERE state NOT IN ('COMPLETED','FAILED')`)
	none("poison tasks are dead-lettered", `SELECT count(*) FROM tasks WHERE payload LIKE 'fail%' AND state <> 'FAILED'`)
	none("every other task completed", `SELECT count(*) FROM tasks WHERE payload NOT LIKE 'fail%' AND state <> 'COMPLETED'`)
	none("transient faults were retried", `SELECT count(*) FROM tasks
		WHERE payload LIKE 'flaky:%' AND attempts < split_part(payload, ':', 2)::int + 1`)

	// Histories. Each event starts where the previous one ended, and each
	// task has exactly one outcome on record.
	none("every history is an unbroken path", `SELECT count(*) FROM (
		SELECT from_state, lag(to_state) OVER (PARTITION BY task_id ORDER BY id) AS prev
		FROM task_events) e WHERE from_state IS DISTINCT FROM prev`)
	none("exactly one outcome per task", `SELECT count(*) FROM (
		SELECT t.id FROM tasks t LEFT JOIN task_events e
			ON e.task_id = t.id AND e.to_state IN ('COMPLETED','FAILED') AND e.from_state = 'RUNNING'
		GROUP BY t.id HAVING count(e.id) <> 1) x`)

	// Fencing. Dispatches number each task's fence 1, 2, 3...; the outcome
	// carries the last of them; and a completion came from the worker that
	// dispatch went to.
	none("fences rise by one per dispatch", `SELECT count(*) FROM (
		SELECT fence, row_number() OVER (PARTITION BY task_id ORDER BY id) AS n
		FROM task_events WHERE to_state = 'DISPATCHED') d WHERE fence <> n`)
	none("outcomes carry the final fence", `SELECT count(*) FROM tasks t JOIN task_events e
		ON e.task_id = t.id AND e.to_state IN ('COMPLETED','FAILED') AND e.from_state = 'RUNNING'
		WHERE e.fence <> t.fence`)
	none("completions come from the dispatched worker", `SELECT count(*) FROM tasks t
		JOIN task_events c ON c.task_id = t.id AND c.to_state = 'COMPLETED'
		JOIN task_events d ON d.task_id = t.id AND d.to_state = 'DISPATCHED' AND d.fence = c.fence
		WHERE c.worker_id <> d.worker_id`)

	// Leadership. Terms are numbered without gaps, never overlap, and every
	// scheduling write fell inside the term that made it.
	none("epochs have no gaps", `SELECT count(*) FROM (
		SELECT epoch, row_number() OVER (ORDER BY epoch) AS n FROM leader_terms) x WHERE epoch <> n`)
	none("terms never overlap", `SELECT count(*) FROM (
		SELECT began_at, lag(expires_at) OVER (ORDER BY epoch) AS prev_end FROM leader_terms) x
		WHERE began_at < prev_end`)
	none("every scheduling write fell inside its term", `SELECT count(*) FROM task_events e
		JOIN leader_terms l ON l.epoch = e.epoch
		WHERE e.at < l.began_at OR e.at >= l.expires_at`)
	none("every scheduling write names a real term", `SELECT count(*) FROM task_events e
		WHERE e.epoch IS NOT NULL AND NOT EXISTS (SELECT 1 FROM leader_terms l WHERE l.epoch = e.epoch)`)

	// The run must actually have been hostile, or the checks prove nothing.
	terms := scalar(`SELECT count(*) FROM leader_terms`)
	recovered := scalar(`SELECT count(*) FROM v_recoveries`)
	lost := scalar(`SELECT count(*) FROM workers WHERE state = 'DEAD'`)
	refused := c.grepLogs("outcome discarded")
	leaseLost := c.grepLogs("attempt abandoned", `reason="lease lost"`)
	selfFenced := c.grepLogs("attempt abandoned", "could not renew leases")
	drained := c.grepLogs("attempt abandoned", "worker shutting down")
	staleLeader := c.grepLogs("fenced: the store refused")
	if terms < 3 || recovered == 0 || refused+leaseLost+selfFenced == 0 {
		t.Errorf("the chaos was too gentle to prove anything: %d terms, %d recoveries, %d zombie attempts",
			terms, recovered, refused+leaseLost+selfFenced)
	}
	t.Logf("leader terms %d; recoveries %d; workers found dead %d", terms, recovered, lost)
	t.Logf("zombie attempts: %d outcomes refused by the fence, %d abandoned on a lost lease, %d abandoned by self-fencing; %d handed back on shutdown",
		refused, leaseLost, selfFenced, drained)
	t.Logf("writes refused to a stale leader: %d", staleLeader)

	// Failover time, the part the database can see: from the moment the
	// previous lease ran out (or was resigned) to the next term. A crashed or
	// paused leader is waited out first, which adds up to one lease before
	// this; a follower's campaign interval bounds the rest.
	var takeovers int
	var median, worst float64
	if err := db.QueryRow(ctx, `SELECT count(*),
			coalesce(percentile_cont(0.5) WITHIN GROUP (ORDER BY ms), 0), coalesce(max(ms), 0)
		FROM (SELECT extract(epoch FROM leaderless_before)::float8 * 1000 AS ms
		      FROM v_leader_terms WHERE leaderless_before IS NOT NULL) x`).
		Scan(&takeovers, &median, &worst); err != nil {
		t.Fatal(err)
	}
	t.Logf("failover: %d new terms, each begun %.0f ms (median) and at most %.0f ms after the previous lease ended (lease 1s, campaigns every 333ms)",
		takeovers, median, worst)
	t.Logf("tasks: %d completed, %d dead-lettered, %d attempts in all",
		scalar(`SELECT count(*) FROM tasks WHERE state = 'COMPLETED'`),
		scalar(`SELECT count(*) FROM tasks WHERE state = 'FAILED'`),
		scalar(`SELECT coalesce(sum(attempts), 0) FROM tasks`))
}

// grepLogs counts the log lines, across every process, containing all of needles.
func (c *cluster) grepLogs(needles ...string) int {
	files, _ := filepath.Glob(filepath.Join(c.dir, "*.log"))
	n := 0
	for _, f := range files {
		b, _ := os.ReadFile(f)
	line:
		for _, l := range strings.Split(string(b), "\n") {
			for _, s := range needles {
				if !strings.Contains(l, s) {
					continue line
				}
			}
			n++
		}
	}
	return n
}
