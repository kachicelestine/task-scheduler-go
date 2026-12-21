// Command coordinator runs one coordinator: the REST API and dashboard, and
// a campaign for the leadership that decides who schedules.
//
//	coordinator [-addr :8080] [-store memory|postgres] [-dsn postgres://...]
//	            [-workers 3] [-algo roundrobin|priority|leastloaded] [-id ...]
//
// With -store memory (the default) everything runs in this one process,
// including -workers embedded workers; nothing needs installing, and
// nothing survives a restart.
//
// With -store postgres, run as many coordinators as you like against one
// database: one leads and schedules, every one serves the API, and when the
// leader dies another takes over within a lease. Workers can be embedded
// (-workers N) or run as separate processes (cmd/worker, with -workers 0
// here), or both.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/kachicelestine/task-scheduler-go/internal/api"
	"github.com/kachicelestine/task-scheduler-go/internal/coordinator"
	"github.com/kachicelestine/task-scheduler-go/internal/scheduler"
	"github.com/kachicelestine/task-scheduler-go/internal/store"
	"github.com/kachicelestine/task-scheduler-go/internal/worker"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "coordinator:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg := coordinator.Config{}
	addr := flag.String("addr", ":8080", "address the API and dashboard listen on")
	backend := flag.String("store", "memory", "state store: memory or postgres")
	dsn := flag.String("dsn", envOr("DATABASE_URL", store.DefaultDSN), "PostgreSQL connection string (or set DATABASE_URL)")
	flag.StringVar(&cfg.ID, "id", "", "coordinator ID, unique in the cluster (default: host:port)")
	workers := flag.Int("workers", 3, "workers to run inside this process (0 for none)")
	algo := flag.String("algo", "", "set the cluster's scheduling algorithm at start-up: "+strings.Join(scheduler.Names(), ", "))
	flag.DurationVar(&cfg.LeaseTTL, "lease", coordinator.DefaultLeaseTTL, "leadership lease")
	flag.DurationVar(&cfg.ClaimTTL, "claim-timeout", coordinator.DefaultClaimTTL, "how long a worker has to claim a dispatch")
	flag.DurationVar(&cfg.DeadAfter, "dead-after", coordinator.DefaultDeadAfter, "heartbeat silence before a worker is marked DEAD")
	open := flag.Bool("open", false, "open the dashboard in a browser once listening")
	verbose := flag.Bool("v", false, "debug logging")
	flag.Parse()

	level := slog.LevelInfo
	if *verbose {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	slog.SetDefault(log)
	cfg.Logger = log

	if *algo != "" {
		if _, err := scheduler.New(*algo); err != nil {
			return err
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Claim the port before anything slow: "the port is taken" and "the
	// database is unreachable" are different problems, and should not be
	// reported as each other.
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		return listenError(*addr, err)
	}
	defer ln.Close()
	port := ln.Addr().(*net.TCPAddr).Port
	if cfg.ID == "" {
		host, _ := os.Hostname()
		cfg.ID = fmt.Sprintf("%s:%d", host, port)
	}
	cfg.Addr = fmt.Sprintf("http://localhost:%d", port)

	st, err := openStore(ctx, *backend, *dsn)
	if err != nil {
		return err
	}
	defer st.Close()
	if *algo != "" {
		if err := st.SetAlgorithm(ctx, *algo); err != nil {
			return fmt.Errorf("set algorithm: %w", err)
		}
	}

	coord := coordinator.New(st, cfg)
	srv := &http.Server{
		Handler:           api.New(st, api.Options{Self: coord.Status, SeenWithin: 3 * cfg.LeaseTTL, Logger: log}).Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	log.Info("coordinator starting", "id", cfg.ID, "store", st.Backend(), "workers", *workers, "dashboard", cfg.Addr)

	var wg sync.WaitGroup
	wg.Go(func() { coord.Run(ctx) })
	for i := 1; i <= *workers; i++ {
		w := worker.New(st, worker.Config{ID: fmt.Sprintf("%s/w%d", cfg.ID, i), Logger: log}, worker.Simulate)
		wg.Go(func() {
			if err := w.Run(ctx); err != nil {
				log.Error("worker stopped", "err", err)
			}
		})
	}

	errc := make(chan error, 1)
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errc <- err
		}
	}()
	if *open {
		openBrowser(cfg.Addr)
	}

	select {
	case err := <-errc:
		stop()
		wg.Wait()
		return err
	case <-ctx.Done():
	}
	log.Info("shutting down")

	// Workers drain while the API keeps answering, so a client can watch
	// its tasks finish or come back to the queue.
	wg.Wait()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return srv.Shutdown(shutdownCtx)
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
				"  Could not reach PostgreSQL. Check that the server is running, that\n"+
				"  the database exists, and that -dsn (or DATABASE_URL) is right.\n"+
				"  To run without a database: -store memory", err)
		}
		return st, nil
	default:
		return nil, fmt.Errorf("unknown store %q (want memory or postgres)", backend)
	}
}

// listenError turns "cannot bind" into something actionable. Address-in-use
// is the common case, and Windows words it differently from everyone else.
func listenError(addr string, err error) error {
	msg := err.Error()
	if errors.Is(err, syscall.EADDRINUSE) ||
		strings.Contains(msg, "address already in use") ||
		strings.Contains(msg, "Only one usage of each socket address") {
		return fmt.Errorf("%s is already in use, probably by another coordinator; "+
			"give this one its own port with -addr :8081", addr)
	}
	return fmt.Errorf("cannot listen on %s: %w", addr, err)
}

// openBrowser points the desktop's browser at url, best effort.
func openBrowser(url string) {
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "windows":
		cmd = exec.Command("rundll32", "url.dll,FileProtocolHandler", url)
	case "darwin":
		cmd = exec.Command("open", url)
	default:
		cmd = exec.Command("xdg-open", url)
	}
	if err := cmd.Start(); err != nil {
		slog.Warn("could not open a browser", "err", err, "url", url)
		return
	}
	go cmd.Wait()
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
