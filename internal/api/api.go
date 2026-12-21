// Package api is the REST gateway. Every coordinator serves it, leader or
// not: all state lives in the store, so a client may use any coordinator and
// a load balancer needs no notion of which one leads.
package api

import (
	"embed"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/kachicelestine/task-scheduler-go/internal/coordinator"
	"github.com/kachicelestine/task-scheduler-go/internal/scheduler"
	"github.com/kachicelestine/task-scheduler-go/internal/store"
	"github.com/kachicelestine/task-scheduler-go/internal/task"
)

//go:embed dashboard.html
var assets embed.FS

// Options configures the server.
type Options struct {
	// Self reports the serving coordinator's own role, for /healthz and
	// /cluster. Optional.
	Self func() coordinator.Status
	// SeenWithin is how recently a coordinator must have reported in to be
	// listed by /cluster. Defaults to three leadership leases.
	SeenWithin time.Duration
	Logger     *slog.Logger
}

// Server is the HTTP layer over a store.
type Server struct {
	st   store.Store
	opts Options
	log  *slog.Logger
}

// New returns a server backed by st.
func New(st store.Store, opts Options) *Server {
	if opts.SeenWithin <= 0 {
		opts.SeenWithin = 3 * coordinator.DefaultLeaseTTL
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &Server{st: st, opts: opts, log: opts.Logger}
}

// Handler builds the router.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("POST /tasks", s.submitTask)
	mux.HandleFunc("GET /tasks", s.listTasks)
	mux.HandleFunc("GET /tasks/{id}/status", s.taskStatus)
	mux.HandleFunc("GET /tasks/{id}/result", s.taskResult)
	mux.HandleFunc("GET /tasks/{id}/events", s.taskEvents)
	mux.HandleFunc("POST /tasks/{id}/retry", s.retryTask)
	mux.HandleFunc("DELETE /tasks/{id}", s.deleteTask)
	mux.HandleFunc("GET /dead-letters", s.deadLetters)
	mux.HandleFunc("GET /stats", s.stats)

	mux.HandleFunc("GET /workers", s.listWorkers)
	mux.HandleFunc("GET /cluster", s.cluster)
	mux.HandleFunc("GET /algorithm", s.getAlgorithm)
	mux.HandleFunc("POST /algorithm", s.setAlgorithm)
	mux.HandleFunc("GET /healthz", s.healthz)
	mux.HandleFunc("GET /{$}", s.dashboard)
	return s.logging(mux)
}

// --- tasks -------------------------------------------------------------------

type submitRequest struct {
	Name        string `json:"name"`
	Payload     string `json:"payload"`
	Priority    int    `json:"priority"`
	MaxAttempts int    `json:"max_attempts"`
}

// POST /tasks accepts a task and returns it, PENDING, with its ID.
func (s *Server) submitTask(w http.ResponseWriter, r *http.Request) {
	var req submitRequest
	if !decode(w, r, &req) {
		return
	}
	t, err := s.st.Create(r.Context(), store.NewTask{
		Name: req.Name, Payload: req.Payload, Priority: req.Priority, MaxAttempts: req.MaxAttempts,
	})
	if err != nil {
		s.storeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, t)
}

// GET /tasks?state=FAILED&limit=50 lists tasks, newest first.
func (s *Server) listTasks(w http.ResponseWriter, r *http.Request) {
	opt := store.ListOptions{State: task.State(r.URL.Query().Get("state"))}
	if v := r.URL.Query().Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 10000 {
			writeError(w, http.StatusBadRequest, "limit must be between 1 and 10000")
			return
		}
		opt.Limit = n
	}
	tasks, err := s.st.List(r.Context(), opt)
	if err != nil {
		s.storeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, tasks)
}

// GET /stats counts tasks by state.
func (s *Server) stats(w http.ResponseWriter, r *http.Request) {
	counts, err := s.st.Counts(r.Context())
	if err != nil {
		s.storeError(w, err)
		return
	}
	out := map[task.State]int{task.StatePending: 0, task.StateDispatched: 0,
		task.StateRunning: 0, task.StateCompleted: 0, task.StateFailed: 0}
	for k, v := range counts {
		out[k] = v
	}
	writeJSON(w, http.StatusOK, out)
}

// GET /dead-letters lists the tasks that used every attempt.
func (s *Server) deadLetters(w http.ResponseWriter, r *http.Request) {
	tasks, err := s.st.List(r.Context(), store.ListOptions{State: task.StateFailed})
	if err != nil {
		s.storeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, tasks)
}

// GET /tasks/{id}/status reports where a task is: its state, its worker, its
// attempts and fence, and its lease or retry deadline.
func (s *Server) taskStatus(w http.ResponseWriter, r *http.Request) {
	t, err := s.st.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		s.storeError(w, err)
		return
	}
	t.Result = "" // the outcome is /result's business
	writeJSON(w, http.StatusOK, t)
}

type resultResponse struct {
	ID       string     `json:"id"`
	State    task.State `json:"state"`
	Result   string     `json:"result,omitempty"`
	Error    string     `json:"error,omitempty"`
	Attempts int        `json:"attempts"`
}

// GET /tasks/{id}/result returns the outcome, or 409 while the task is not
// finished: a result does not exist until the task is COMPLETED or FAILED.
func (s *Server) taskResult(w http.ResponseWriter, r *http.Request) {
	t, err := s.st.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		s.storeError(w, err)
		return
	}
	code := http.StatusOK
	if !t.State.Terminal() {
		code = http.StatusConflict
	}
	writeJSON(w, code, resultResponse{ID: t.ID, State: t.State, Result: t.Result, Error: t.Error, Attempts: t.Attempts})
}

// GET /tasks/{id}/events returns the task's history. The history outlives
// the task, so this still answers for a deleted ID.
func (s *Server) taskEvents(w http.ResponseWriter, r *http.Request) {
	events, err := s.st.Events(r.Context(), r.PathValue("id"))
	if err != nil {
		s.storeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, events)
}

// POST /tasks/{id}/retry sends a dead-lettered task back to the queue with
// its attempts reset.
func (s *Server) retryTask(w http.ResponseWriter, r *http.Request) {
	t, err := s.st.Retry(r.Context(), r.PathValue("id"))
	if err != nil {
		s.storeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, t)
}

// DELETE /tasks/{id} forgets a task. A worker still running it finds its
// lease lost when it reports, and the outcome is discarded.
func (s *Server) deleteTask(w http.ResponseWriter, r *http.Request) {
	if err := s.st.Delete(r.Context(), r.PathValue("id")); err != nil {
		s.storeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// --- the cluster -------------------------------------------------------------

func (s *Server) listWorkers(w http.ResponseWriter, r *http.Request) {
	ws, err := s.st.Workers(r.Context())
	if err != nil {
		s.storeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, ws)
}

type clusterResponse struct {
	store.Cluster
	Self *coordinator.Status `json:"self,omitempty"`
}

// GET /cluster reports the leader, the live coordinators, and which of them
// answered.
func (s *Server) cluster(w http.ResponseWriter, r *http.Request) {
	c, err := s.st.Cluster(r.Context(), s.opts.SeenWithin)
	if err != nil {
		s.storeError(w, err)
		return
	}
	out := clusterResponse{Cluster: c}
	if s.opts.Self != nil {
		self := s.opts.Self()
		out.Self = &self
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) getAlgorithm(w http.ResponseWriter, r *http.Request) {
	c, err := s.st.Cluster(r.Context(), 0)
	if err != nil {
		s.storeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"algorithm": c.Leader.Algorithm,
		"available": scheduler.Names(),
	})
}

// POST /algorithm changes the algorithm for the whole cluster. The leader
// picks it up when it next renews its lease, within a third of a lease.
func (s *Server) setAlgorithm(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Algorithm string `json:"algorithm"`
	}
	if !decode(w, r, &req) {
		return
	}
	if _, err := scheduler.New(req.Algorithm); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := s.st.SetAlgorithm(r.Context(), req.Algorithm); err != nil {
		s.storeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"algorithm": req.Algorithm})
}

// GET /healthz reports whether this coordinator can reach the store, and
// its role. It answers 503 when the store is unreachable.
func (s *Server) healthz(w http.ResponseWriter, r *http.Request) {
	body := map[string]any{"store": s.st.Backend()}
	if s.opts.Self != nil {
		self := s.opts.Self()
		body["coordinator"], body["role"] = self.ID, self.Role
	}
	if _, err := s.st.Cluster(r.Context(), 0); err != nil {
		body["status"], body["error"] = "unavailable", err.Error()
		writeJSON(w, http.StatusServiceUnavailable, body)
		return
	}
	body["status"] = "ok"
	writeJSON(w, http.StatusOK, body)
}

func (s *Server) dashboard(w http.ResponseWriter, _ *http.Request) {
	page, err := assets.ReadFile("dashboard.html")
	if err != nil {
		writeError(w, http.StatusInternalServerError, "dashboard missing")
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write(page)
}

// --- helpers -----------------------------------------------------------------

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		writeError(w, http.StatusBadRequest, "body must be a JSON object: "+err.Error())
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

// storeError maps the store's errors to statuses: the client's mistakes are
// 4xx, and anything else is the store failing, which is a 503 because the
// store is a database on a socket and the condition is usually temporary.
func (s *Server) storeError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, "no such task")
	case errors.Is(err, store.ErrInvalid):
		writeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, store.ErrNotRetryable):
		writeError(w, http.StatusConflict, err.Error())
	default:
		s.log.Error("store", "err", err)
		writeError(w, http.StatusServiceUnavailable, "state store unavailable")
	}
}

// logging records writes. Reads are the dashboard polling, and too many to log.
func (s *Server) logging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			next.ServeHTTP(w, r)
			return
		}
		start := time.Now()
		next.ServeHTTP(w, r)
		s.log.Debug("request", "method", r.Method, "path", r.URL.Path, "took", time.Since(start))
	})
}
