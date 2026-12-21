package store

import (
	"context"
	"sync"
)

// Waker is implemented by stores that can tell a process when there may be
// work for it, so that it need not wait for its next poll. Both stores here
// implement it. Polling stays on as the backstop: a wake-up can be lost (a
// listener reconnecting, say), and nothing depends on one arriving.
type Waker interface {
	// WakeOnDispatch signals, until ctx is done, whenever tasks may have
	// been dispatched to workerID.
	WakeOnDispatch(ctx context.Context, workerID string) <-chan struct{}
	// WakeOnChange signals, until ctx is done, whenever the leader may have
	// something new to do: a task submitted or requeued, a slot freed, a
	// worker joined.
	WakeOnChange(ctx context.Context) <-chan struct{}
}

// hub fans wake-ups out to subscribers. Each subscriber's channel holds at
// most one pending signal, so a burst of events costs one wake-up.
type hub struct {
	mu       sync.Mutex
	dispatch map[string]map[chan struct{}]bool
	change   map[chan struct{}]bool
	onFirst  func() // called once, on the first subscription
	started  bool
}

func (h *hub) subscribe(ctx context.Context, workerID string) <-chan struct{} {
	ch := make(chan struct{}, 1)
	h.mu.Lock()
	if h.dispatch == nil {
		h.dispatch = make(map[string]map[chan struct{}]bool)
		h.change = make(map[chan struct{}]bool)
	}
	if workerID == "" {
		h.change[ch] = true
	} else {
		if h.dispatch[workerID] == nil {
			h.dispatch[workerID] = make(map[chan struct{}]bool)
		}
		h.dispatch[workerID][ch] = true
	}
	first := !h.started && h.onFirst != nil
	h.started = true
	h.mu.Unlock()
	if first {
		h.onFirst()
	}

	go func() {
		<-ctx.Done()
		h.mu.Lock()
		defer h.mu.Unlock()
		if workerID == "" {
			delete(h.change, ch)
		} else {
			delete(h.dispatch[workerID], ch)
		}
	}()
	return ch
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (h *hub) wakeWorker(id string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for ch := range h.dispatch[id] {
		signal(ch)
	}
}

func (h *hub) wakeChange() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for ch := range h.change {
		signal(ch)
	}
}

// wakeAll is for after a gap in which wake-ups may have been missed.
func (h *hub) wakeAll() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for ch := range h.change {
		signal(ch)
	}
	for _, subs := range h.dispatch {
		for ch := range subs {
			signal(ch)
		}
	}
}
