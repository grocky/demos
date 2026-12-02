// Package timeline records what each layer observed during a run, so the demo can show where and when
// cancellation landed. Every layer emits events into a shared Hub; the run they belong to is identified by a
// run ID carried in the context.
package timeline

import (
	"context"
	"sync"
	"time"
)

// Layer is the part of the system that emitted an event.
type Layer string

const (
	LayerClient Layer = "client"
	LayerHTTP   Layer = "http"
	LayerApp    Layer = "app"
	LayerDB     Layer = "db"
)

// Kind says what happened.
type Kind string

const (
	KindStart     Kind = "start"
	KindDone      Kind = "done"
	KindCancelled Kind = "cancelled"
	KindError     Kind = "error"
	KindInfo      Kind = "info"
	// KindFinished ends a run's request: the app has returned. Detached work it started in the background
	// may still report afterwards, and so may work it stopped waiting for without stopping it.
	KindFinished Kind = "finished"
)

// Event is one observation by one layer during a run.
type Event struct {
	RunID   string        `json:"runId"`
	Elapsed time.Duration `json:"elapsed"` // since the run started, in nanoseconds on the wire
	Layer   Layer         `json:"layer"`
	Step    string        `json:"step,omitempty"`
	Kind    Kind          `json:"kind"`
	Message string        `json:"message,omitempty"`
	Err     string        `json:"err,omitempty"`   // ctx.Err() or the step's error
	Cause   string        `json:"cause,omitempty"` // context.Cause(ctx), when it differs from Err
	// Orphaned marks work that went ahead after the run had already ended for its caller: nobody was
	// waiting for it any more. Cancellations landing late are not orphaned work, and neither is detached work.
	Orphaned bool `json:"orphaned,omitempty"`
	// Detached marks work split off on purpose to outlive its caller, such as an audit write: bounded by its
	// own timeout and waited for by its owner, unlike orphaned work.
	Detached bool `json:"detached,omitempty"`
}

type (
	runIDKey    struct{}
	detachedKey struct{}
)

// WithDetached marks work done under the returned context as detached on purpose, so its events are not
// mistaken for orphaned work. It labels the work; cutting it off from cancellation is WithoutCancel's job.
func WithDetached(ctx context.Context) context.Context {
	return context.WithValue(ctx, detachedKey{}, true)
}

// WithRunID returns a context carrying the run ID that Emit attributes events to.
func WithRunID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, runIDKey{}, id)
}

// WithTagsOf returns dst carrying src's timeline tags: its run ID and detached marker. Nothing else of src
// comes along, cancellation included. It exists so that the demo's deliberately wrong code, which hands work
// a fresh context, can still show that work on the run's timeline; real code would lose those tags too.
func WithTagsOf(dst, src context.Context) context.Context {
	if id, ok := RunID(src); ok {
		dst = WithRunID(dst, id)
	}
	if detached, _ := src.Value(detachedKey{}).(bool); detached {
		dst = WithDetached(dst)
	}
	return dst
}

// RunID returns the run ID carried by ctx, if any.
func RunID(ctx context.Context) (string, bool) {
	id, ok := ctx.Value(runIDKey{}).(string)
	return id, ok
}

// Hub holds the timelines of the most recent runs.
type Hub struct {
	maxRuns int

	mu    sync.Mutex
	runs  map[string]*Run
	order []string // run IDs, oldest first
}

// NewHub returns a Hub that remembers at most maxRuns runs, evicting the oldest first.
func NewHub(maxRuns int) *Hub {
	return &Hub{maxRuns: maxRuns, runs: make(map[string]*Run)}
}

// StartRun begins recording a new run. Elapsed times are measured from this call.
func (h *Hub) StartRun(id string) *Run {
	r := &Run{start: time.Now(), changed: make(chan struct{})}

	h.mu.Lock()
	defer h.mu.Unlock()
	h.runs[id] = r
	h.order = append(h.order, id)
	for len(h.order) > h.maxRuns {
		delete(h.runs, h.order[0])
		h.order = h.order[1:]
	}
	return r
}

// Run returns a recent run by ID.
func (h *Hub) Run(id string) (*Run, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	r, ok := h.runs[id]
	return r, ok
}

// Emit records e against the run identified by ctx. Events for unknown or evicted runs are dropped: the
// timeline is a demo aid and must never break the work it observes.
func (h *Hub) Emit(ctx context.Context, e Event) {
	id, ok := RunID(ctx)
	if !ok {
		return
	}
	r, ok := h.Run(id)
	if !ok {
		return
	}
	e.RunID = id
	e.Detached, _ = ctx.Value(detachedKey{}).(bool)
	r.add(e)
}

// EmitOutcome records how a step ended. A step that returns an error after its context was cancelled is
// recorded as cancelled, with ctx.Err() and context.Cause(ctx), even when the error came from somewhere
// else (Postgres reports its own "canceling statement" error, for example). That other error is kept in
// Message, so the audience can see exactly what each layer reported.
func (h *Hub) EmitOutcome(ctx context.Context, layer Layer, step string, err error) {
	e := Event{Layer: layer, Step: step}
	switch {
	case err == nil:
		e.Kind = KindDone
	case ctx.Err() != nil:
		e.Kind = KindCancelled
		e.Err = ctx.Err().Error()
		if cause := context.Cause(ctx); cause != nil && cause != ctx.Err() {
			e.Cause = cause.Error()
		}
		if err.Error() != ctx.Err().Error() {
			e.Message = err.Error()
		}
	default:
		e.Kind = KindError
		e.Err = err.Error()
	}
	h.Emit(ctx, e)
}

// Run is the timeline of a single run.
type Run struct {
	start time.Time

	mu      sync.Mutex
	events  []Event
	ended   bool
	changed chan struct{} // closed and replaced whenever events change
}

// End marks the moment the run ended for its caller. Work recorded afterwards is flagged Orphaned.
func (r *Run) End() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ended = true
}

// Since returns the events from index n onwards, and a channel that is closed when more events arrive.
func (r *Run) Since(n int) ([]Event, <-chan struct{}) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if n > len(r.events) {
		n = len(r.events)
	}
	out := make([]Event, len(r.events)-n)
	copy(out, r.events[n:])
	return out, r.changed
}

func (r *Run) add(e Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e.Elapsed = time.Since(r.start)
	// Cancelling and finishing are how a run should respond once its caller has gone; anything else is
	// work carrying on for nobody.
	e.Orphaned = r.ended && !e.Detached && e.Kind != KindCancelled && e.Kind != KindFinished
	r.events = append(r.events, e)
	close(r.changed)
	r.changed = make(chan struct{})
}
