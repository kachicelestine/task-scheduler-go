// Package api is the REST gateway: the only way a client talks to the system.
package api

import (
	"embed"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/kachicelestine/task-scheduler-go/internal/scheduler"
	"github.com/kachicelestine/task-scheduler-go/internal/store"
	"github.com/kachicelestine/task-scheduler-go/internal/task"
	"github.com/kachicelestine/task-scheduler-go/internal/worker"
)

//go:embed dashboard.html
var assets embed.FS

// Options carries the extras the dashboard displays but the scheduler does
// not need to run.
type Options struct {
	// LogoPath is an optional image file served at /brand/logo, so a
	// department can put its own crest in the header without rebuilding.
	LogoPath string
	// Recovered is how many in-flight tasks start-up rescued from the
	// previous run. The durability experiment reads it back.
	Recovered int
}

// Server wires the HTTP layer to the store and the worker pool.
type Server struct {
	store store.Store
	pool  *worker.Pool
	opts  Options
}

// New returns a Server backed by st and pool.
func New(st store.Store, pool *worker.Pool, opts Options) *Server {
	return &Server{store: st, pool: pool, opts: opts}
}

// Handler builds the router. Go 1.22's ServeMux matches on method and path
// wildcards, so the four required endpoints need no third-party router.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	// The four endpoints the specification requires.
	mux.HandleFunc("POST /tasks", s.submitTask)
	mux.HandleFunc("GET /tasks/{id}/status", s.taskStatus)
	mux.HandleFunc("GET /tasks/{id}/result", s.taskResult)
	mux.HandleFunc("DELETE /tasks/{id}", s.deleteTask)

	// Supporting endpoints the dashboard reads.
	mux.HandleFunc("GET /tasks/{id}/events", s.taskEvents)
	mux.HandleFunc("GET /tasks", s.listTasks)
	mux.HandleFunc("GET /workers", s.listWorkers)
	mux.HandleFunc("GET /algorithm", s.getAlgorithm)
	mux.HandleFunc("POST /algorithm", s.setAlgorithm)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{
			"status": "ok", "store": s.store.Backend(),
		})
	})

	mux.HandleFunc("GET /recovery", s.recovery)
	mux.HandleFunc("GET /brand/logo", s.logo)
	mux.HandleFunc("GET /", s.dashboard)
	return logging(mux)
}

// --- required endpoints -----------------------------------------------------

type submitRequest struct {
	Name     string `json:"name"`
	Payload  string `json:"payload"`
	Priority int    `json:"priority"`
}

// POST /tasks accepts a task and returns it with its assigned ID.
func (s *Server) submitTask(w http.ResponseWriter, r *http.Request) {
	var req submitRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "body must be JSON: "+err.Error())
		return
	}
	if strings.TrimSpace(req.Name) == "" {
		writeError(w, http.StatusBadRequest, "name is required")
		return
	}
	t, err := s.store.Create(r.Context(), req.Name, req.Payload, req.Priority)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, t)
}

type statusResponse struct {
	ID        string     `json:"id"`
	Name      string     `json:"name"`
	State     task.State `json:"state"`
	Priority  int        `json:"priority"`
	WorkerID  string     `json:"worker_id,omitempty"`
	Algorithm string     `json:"algorithm,omitempty"`
	CreatedAt time.Time  `json:"created_at"`
	UpdatedAt time.Time  `json:"updated_at"`
}

// GET /tasks/{id}/status reports where a task is in its lifecycle.
func (s *Server) taskStatus(w http.ResponseWriter, r *http.Request) {
	t, err := s.store.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, statusResponse{
		ID: t.ID, Name: t.Name, State: t.State, Priority: t.Priority,
		WorkerID: t.WorkerID, Algorithm: t.Algorithm,
		CreatedAt: t.CreatedAt, UpdatedAt: t.UpdatedAt,
	})
}

type resultResponse struct {
	ID     string     `json:"id"`
	State  task.State `json:"state"`
	Result string     `json:"result,omitempty"`
	Error  string     `json:"error,omitempty"`
}

// GET /tasks/{id}/result returns the outcome, or 409 if the task is still
// in flight -- a result does not exist until the task reaches a terminal state.
func (s *Server) taskResult(w http.ResponseWriter, r *http.Request) {
	t, err := s.store.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if !t.State.Terminal() {
		writeJSON(w, http.StatusConflict, resultResponse{ID: t.ID, State: t.State})
		return
	}
	writeJSON(w, http.StatusOK, resultResponse{
		ID: t.ID, State: t.State, Result: t.Result, Error: t.Error,
	})
}

// DELETE /tasks/{id} forgets a task. A worker already executing it discovers
// the task is gone when it tries to record the outcome, and drops the result.
func (s *Server) deleteTask(w http.ResponseWriter, r *http.Request) {
	if err := s.store.Delete(r.Context(), r.PathValue("id")); err != nil {
		writeStoreError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// GET /tasks/{id}/events returns the task's audit trail. The trail survives
// the task, so this still answers for an id that has been deleted.
func (s *Server) taskEvents(w http.ResponseWriter, r *http.Request) {
	events, err := s.store.Events(r.Context(), r.PathValue("id"))
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, events)
}

// --- supporting endpoints ---------------------------------------------------

func (s *Server) listTasks(w http.ResponseWriter, r *http.Request) {
	tasks, err := s.store.List(r.Context())
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, tasks)
}

func (s *Server) listWorkers(w http.ResponseWriter, r *http.Request) {
	workers, err := s.pool.Workers(r.Context())
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, workers)
}

func (s *Server) getAlgorithm(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"algorithm": s.pool.Algorithm(),
		"available": scheduler.Names(),
		"store":     s.store.Backend(),
	})
}

func (s *Server) setAlgorithm(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Algorithm string `json:"algorithm"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "body must be JSON: "+err.Error())
		return
	}
	if err := s.pool.SetAlgorithm(req.Algorithm); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"algorithm": s.pool.Algorithm()})
}

// GET /recovery reports what start-up rescued from the previous run. The
// guided lab uses it to prove durability after a deliberate crash.
func (s *Server) recovery(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"requeued": s.opts.Recovered,
		"store":    s.store.Backend(),
		"durable":  s.store.Backend() != "memory",
	})
}

// GET /brand/logo serves the image given to -logo, if any.
func (s *Server) logo(w http.ResponseWriter, r *http.Request) {
	if s.opts.LogoPath == "" {
		writeError(w, http.StatusNotFound, "no logo configured (use -logo)")
		return
	}
	http.ServeFile(w, r, s.opts.LogoPath)
}

func (s *Server) dashboard(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		writeError(w, http.StatusNotFound, "no such endpoint")
		return
	}
	page, err := assets.ReadFile("dashboard.html")
	if err != nil {
		writeError(w, http.StatusInternalServerError, "dashboard missing")
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write(page)
}

// --- helpers ----------------------------------------------------------------

func writeJSON(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		log.Printf("write response: %v", err)
	}
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

// writeStoreError keeps the distinction the API cares about: a missing task
// is the client's mistake (404), anything else is the store failing (503),
// and the difference matters when the store is a database on a socket.
func writeStoreError(w http.ResponseWriter, err error) {
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "no such task")
		return
	}
	log.Printf("store: %v", err)
	writeError(w, http.StatusServiceUnavailable, "state store unavailable: "+err.Error())
}

// logging prints one line per request, which is what makes the terminal a
// usable second view of the demo alongside the dashboard.
func logging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/tasks" && r.Method == http.MethodGet || r.URL.Path == "/workers" {
			next.ServeHTTP(w, r) // dashboard polling; too noisy to log
			return
		}
		start := time.Now()
		next.ServeHTTP(w, r)
		log.Printf("%s %s (%s)", r.Method, r.URL.Path, time.Since(start).Round(time.Microsecond))
	})
}
