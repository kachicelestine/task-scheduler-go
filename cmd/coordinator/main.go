// Command coordinator is the whole Phase 1 system in one process: the REST
// API gateway, the task store, the scheduler, and the worker pool.
//
// Usage:
//
//	coordinator [-addr :8080] [-algo roundrobin|priority|leastloaded]
//	            [-workers 3] [-store memory|postgres] [-dsn postgres://...]
//
// With -store memory (the default) nothing needs to be installed. With
// -store postgres, task state, the audit trail and the worker registry live
// in PostgreSQL and survive a restart.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/kachicelestine/task-scheduler-go/internal/api"
	"github.com/kachicelestine/task-scheduler-go/internal/scheduler"
	"github.com/kachicelestine/task-scheduler-go/internal/store"
	"github.com/kachicelestine/task-scheduler-go/internal/worker"
)

func main() {
	log.SetFlags(log.Ltime)
	if err := run(); err != nil {
		// A console window opened by double-clicking a .bat closes the instant
		// the process exits, taking the error message with it. Write it to a
		// file as well so the reason is always recoverable.
		recordFatal(err)
		log.Fatalf("coordinator: %v", err)
	}
}

// recordFatal appends a start-up failure to coordinator-error.log, beside the
// executable. Best effort: if it cannot be written, the console message stands.
func recordFatal(cause error) {
	exe, err := os.Executable()
	if err != nil {
		return
	}
	f, err := os.OpenFile(filepath.Join(filepath.Dir(exe), "coordinator-error.log"),
		os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return
	}
	defer f.Close()
	fmt.Fprintf(f, "%s  %v\n\n", time.Now().Format(time.RFC3339), cause)
}

func run() error {
	addr := flag.String("addr", ":8080", "address the API gateway listens on")
	algo := flag.String("algo", scheduler.RoundRobinName,
		"scheduling algorithm: "+strings.Join(scheduler.Names(), ", "))
	workers := flag.Int("workers", 3, "number of workers in the pool")
	backend := flag.String("store", "memory", "state store: memory or postgres")
	dsn := flag.String("dsn", defaultDSN(), "PostgreSQL connection string (-store postgres)")
	logo := flag.String("logo", "", "optional image file to show in the dashboard header")
	open := flag.Bool("open", true, "open the dashboard in a browser once the server is listening")
	flag.Parse()

	sched, err := scheduler.New(*algo)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Claim the port before anything expensive. It is the cheapest thing that
	// can fail, and "the port is taken" is a very different problem from "the
	// database is unreachable" -- reporting the wrong one wastes an evening.
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		return listenError(*addr, err)
	}
	defer ln.Close()

	st, err := openStore(ctx, *backend, *dsn)
	if err != nil {
		return err
	}
	defer st.Close()

	// Anything left mid-flight by a previous run has no worker behind it any
	// more. Recover it before the dispatcher starts handing out new work.
	requeued, err := st.RequeueOrphans(ctx)
	if err != nil {
		return fmt.Errorf("recover in-flight tasks: %w", err)
	}
	if requeued > 0 {
		log.Printf("recovered %d task(s) left in flight by the previous run", requeued)
	}

	pool := worker.NewPool(st, sched, *workers)
	if err := pool.Start(ctx); err != nil {
		return err
	}
	defer pool.Stop()

	srv := &http.Server{
		Handler:           api.New(st, pool, api.Options{LogoPath: *logo, Recovered: requeued}).Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	url := "http://localhost" + displayAddr(*addr)
	log.Printf("store:     %s", st.Backend())
	log.Printf("algorithm: %s | workers: %d", sched.Name(), *workers)
	log.Printf("dashboard: %s", url)
	log.Printf("press Ctrl+C to stop")

	errc := make(chan error, 1)
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errc <- err
		}
	}()

	// Only now, with the listener already accepting, is it safe to send a
	// browser at it. Opening it earlier is a race the browser loses whenever
	// start-up fails -- it lands on a connection-refused page.
	if *open {
		openBrowser(url)
	}

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
		log.Print("shutting down")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return srv.Shutdown(shutdownCtx)
}

// listenError turns "cannot bind" into something a person can act on. The
// address-in-use case is by far the most common, and Windows words it
// differently from every other platform.
func listenError(addr string, err error) error {
	msg := err.Error()
	inUse := errors.Is(err, syscall.EADDRINUSE) ||
		strings.Contains(msg, "address already in use") ||
		strings.Contains(msg, "Only one usage of each socket address")
	if !inUse {
		return fmt.Errorf("cannot listen on %s: %w", addr, err)
	}
	return fmt.Errorf("port %s is already in use\n\n"+
		"  Something is already listening there -- almost always another\n"+
		"  coordinator you started earlier and left running. Close that window\n"+
		"  (or press Ctrl+C in it) and start this one again.\n\n"+
		"  To run both at once, give this one its own port:\n"+
		"      coordinator.exe -addr :8081", displayAddr(addr))
}

// openBrowser points the desktop's default browser at url. It is best effort:
// if it fails, the URL is already printed on the console.
func openBrowser(url string) {
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "windows":
		// rundll32 avoids the quoting traps of `cmd /c start`.
		cmd = exec.Command("rundll32", "url.dll,FileProtocolHandler", url)
	case "darwin":
		cmd = exec.Command("open", url)
	default:
		cmd = exec.Command("xdg-open", url)
	}
	if err := cmd.Start(); err != nil {
		log.Printf("could not open a browser (%v) -- open %s yourself", err, url)
		return
	}
	go cmd.Wait() // reap the child rather than leaving a zombie
}

// openStore builds the state store named by -store.
func openStore(ctx context.Context, backend, dsn string) (store.Store, error) {
	switch backend {
	case "memory":
		return store.NewMemory(), nil
	case "postgres":
		st, err := store.OpenPostgres(ctx, dsn)
		if err != nil {
			return nil, fmt.Errorf("%w\n\n"+
				"  The coordinator could not reach PostgreSQL. Check that the server is\n"+
				"  running, that the 'scheduler' database exists, and that -dsn is right.\n"+
				"  To run without a database at all, use: -store memory", err)
		}
		return st, nil
	default:
		return nil, fmt.Errorf("unknown store %q (want memory or postgres)", backend)
	}
}

// defaultDSN prefers DATABASE_URL when it is set, so the connection string
// need not be typed on the command line or baked into the binary.
func defaultDSN() string {
	if v := os.Getenv("DATABASE_URL"); v != "" {
		return v
	}
	return store.DefaultDSN
}

// displayAddr turns ":8080" into ":8080" and "0.0.0.0:8080" into ":8080"
// so the printed URL is always clickable.
func displayAddr(addr string) string {
	if i := strings.LastIndex(addr, ":"); i >= 0 {
		return fmt.Sprintf(":%s", addr[i+1:])
	}
	return addr
}
