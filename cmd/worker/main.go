// Command worker runs one worker process against a PostgreSQL store.
//
//	worker [-dsn postgres://...] [-id worker-a] [-capacity 2]
//
// Run as many as you like, on as many machines as can reach the database.
// A worker needs no address and accepts no connections: it finds its work in
// the store, where the leading coordinator dispatched it. SIGINT or SIGTERM
// drains it: running attempts get -drain to finish, and anything left is
// handed back without using up an attempt. SIGKILL is the crash case, and
// is what the leases are for.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/kachicelestine/task-scheduler-go/internal/store"
	"github.com/kachicelestine/task-scheduler-go/internal/worker"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "worker:", err)
		os.Exit(1)
	}
}

func run() error {
	host, _ := os.Hostname()
	cfg := worker.Config{}
	dsn := flag.String("dsn", envOr("DATABASE_URL", store.DefaultDSN), "PostgreSQL connection string (or set DATABASE_URL)")
	flag.StringVar(&cfg.ID, "id", fmt.Sprintf("%s-%d", host, os.Getpid()),
		"worker ID; reuse it across restarts to keep one registry entry")
	flag.IntVar(&cfg.Capacity, "capacity", worker.DefaultCapacity, "attempts run at once")
	flag.DurationVar(&cfg.Heartbeat, "heartbeat", worker.DefaultHeartbeat, "how often to renew leases")
	flag.DurationVar(&cfg.LeaseTTL, "lease", worker.DefaultLeaseTTL, "how long each lease renewal lasts")
	flag.DurationVar(&cfg.AttemptTimeout, "timeout", worker.DefaultAttemptTimeout, "the longest one attempt may run")
	flag.DurationVar(&cfg.Drain, "drain", worker.DefaultDrain, "how long shutdown waits for running attempts")
	verbose := flag.Bool("v", false, "log every completed attempt")
	flag.Parse()

	level := slog.LevelInfo
	if *verbose {
		level = slog.LevelDebug
	}
	cfg.Logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	if cfg.Heartbeat*2 > cfg.LeaseTTL {
		return fmt.Errorf("-lease (%s) must allow at least two heartbeats (-heartbeat %s)", cfg.LeaseTTL, cfg.Heartbeat)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	st, err := store.OpenPostgres(ctx, *dsn)
	if err != nil {
		return err
	}
	defer st.Close()

	return worker.New(st, cfg, worker.Simulate).Run(ctx)
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
