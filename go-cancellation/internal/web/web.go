// Package web is the HTTP layer of the demo. It serves the UI and the API, and is where cancellation from
// the outside world (a client hanging up) enters the server.
package web

import (
	"context"
	"crypto/rand"
	"database/sql"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	goruntime "runtime"
	"sync"
	"time"

	"github.com/grocky/demos/go-cancellation/internal/report"
	"github.com/grocky/demos/go-cancellation/internal/scenario"
	"github.com/grocky/demos/go-cancellation/internal/store"
	"github.com/grocky/demos/go-cancellation/internal/timeline"
)

//go:embed ui
var uiFiles embed.FS

// ErrRequestTimeout is the cause recorded when a run takes longer than the server allows.
var ErrRequestTimeout = errors.New("request timeout")

// ErrClientDeadline is the cause recorded when a run reaches the deadline its client sent in the
// X-Request-Deadline header.
var ErrClientDeadline = errors.New("client deadline")

// appCallTimeout is the timeout the http-app propagation modes put around the app call.
const appCallTimeout = 5 * time.Second

// DeadlineHeader carries the client's deadline for a run, as an RFC 3339 timestamp. Unlike a client hanging
// up, a deadline does not cross the process boundary by itself: the client has to send it.
const DeadlineHeader = "X-Request-Deadline"

// Generator is what the HTTP layer needs from the app layer.
type Generator interface {
	Generate(ctx context.Context, req report.Request) (report.Report, error)
	// Scoring reports the app's scoring gauges: work that may outlive its caller.
	Scoring() report.ScoringStats
}

// ActivitySource reports what the database is doing right now: the queries running on the server, and the
// state of the connection pool.
type ActivitySource interface {
	Activity(ctx context.Context) ([]store.ActiveQuery, error)
	PoolStats() sql.DBStats
}

// Runtime is what GET /api/runtime reports: the gauges that show work outliving its caller.
type Runtime struct {
	Goroutines int                 `json:"goroutines"`
	Scoring    report.ScoringStats `json:"scoring"`
	Pool       PoolStats           `json:"pool"`
}

// PoolStats is the state of the database connection pool. Queries nobody can cancel hold connections, and
// healthy runs then wait for one.
type PoolStats struct {
	Open         int           `json:"open"`
	InUse        int           `json:"inUse"`
	Idle         int           `json:"idle"`
	WaitCount    int64         `json:"waitCount"`
	WaitDuration time.Duration `json:"waitDuration"`
}

// RunLine is one line of the newline-delimited JSON stream that POST /api/runs responds with: an event as it
// happens, then a single final result.
type RunLine struct {
	Type   string          `json:"type"` // "event" or "result"
	Event  *timeline.Event `json:"event,omitempty"`
	Report *report.Report  `json:"report,omitempty"`
	Error  string          `json:"error,omitempty"`
	Cause  string          `json:"cause,omitempty"`
}

// StartRunRequest is the body of POST /api/runs.
type StartRunRequest struct {
	Scenario   string          `json:"scenario"`
	CustomerID int64           `json:"customerId,omitempty"` // defaults to 1
	Knobs      json.RawMessage `json:"knobs,omitempty"`      // overrides applied to the scenario's knobs
}

// Server serves the demo's UI and API.
type Server struct {
	gen      Generator
	activity ActivitySource
	hub      *timeline.Hub
	logger   *slog.Logger

	mu       sync.Mutex
	inFlight map[string]struct{} // IDs of runs being generated right now
}

// NewServer returns a Server that runs reports with gen, shows database activity from activity, and records
// run timelines in hub.
func NewServer(gen Generator, activity ActivitySource, hub *timeline.Hub, logger *slog.Logger) *Server {
	return &Server{gen: gen, activity: activity, hub: hub, logger: logger, inFlight: make(map[string]struct{})}
}

// Handler returns the server's routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		http.ServeFileFS(w, r, uiFiles, "ui/index.html")
	})
	mux.Handle("GET /ui/", http.FileServerFS(uiFiles))
	mux.HandleFunc("GET /api/scenarios", s.listScenarios)
	mux.HandleFunc("POST /api/runs", s.startRun)
	mux.HandleFunc("GET /api/runs/{id}/events", s.runEvents)
	mux.HandleFunc("GET /api/db/activity", s.dbActivity)
	mux.HandleFunc("GET /api/runtime", s.runtime)
	return mux
}

// runEvents returns a run's whole timeline. After a client hangs up it can no longer read the stream, but the
// server keeps recording what happens next; this is how the client finds out.
func (s *Server) runEvents(w http.ResponseWriter, r *http.Request) {
	run, ok := s.hub.Run(r.PathValue("id"))
	if !ok {
		http.Error(w, "no such run (it may have been evicted)", http.StatusNotFound)
		return
	}
	events, _ := run.Since(0)
	s.writeJSON(w, events)
}

// dbActivity reports the demo's queries running on the Postgres server, straight from pg_stat_activity.
func (s *Server) dbActivity(w http.ResponseWriter, r *http.Request) {
	queries, err := s.activity.Activity(r.Context())
	if err != nil {
		s.logger.Warn("reading database activity", "err", err)
		http.Error(w, "database activity unavailable", http.StatusServiceUnavailable)
		return
	}
	if queries == nil {
		queries = []store.ActiveQuery{}
	}
	s.writeJSON(w, queries)
}

func (s *Server) runtime(w http.ResponseWriter, _ *http.Request) {
	p := s.activity.PoolStats()
	s.writeJSON(w, Runtime{
		Goroutines: goruntime.NumGoroutine(),
		Scoring:    s.gen.Scoring(),
		Pool: PoolStats{Open: p.OpenConnections, InUse: p.InUse, Idle: p.Idle,
			WaitCount: p.WaitCount, WaitDuration: p.WaitDuration},
	})
}

func (s *Server) writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(v); err != nil {
		s.logger.Warn("writing response", "err", err)
	}
}

func (s *Server) listScenarios(w http.ResponseWriter, _ *http.Request) {
	s.writeJSON(w, scenario.Catalog())
}

// startRun runs a scenario and streams its timeline back as it happens. Because the work and its events
// share one request, a client that stops reading and hangs up cancels the request's context, and with it
// the run.
func (s *Server) startRun(w http.ResponseWriter, r *http.Request) {
	var body StartRunRequest
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "invalid request body: "+err.Error(), http.StatusBadRequest)
		return
	}
	sc, ok := scenario.Find(body.Scenario)
	if !ok {
		http.Error(w, "unknown scenario "+body.Scenario, http.StatusBadRequest)
		return
	}
	knobs, err := sc.Knobs.WithOverrides(body.Knobs)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if body.CustomerID == 0 {
		body.CustomerID = 1
	}
	deadline, hasDeadline, err := clientDeadline(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if hasDeadline && !time.Now().Before(deadline) {
		// The client has already given up: starting the work would be for nobody.
		http.Error(w, "X-Request-Deadline has already passed", http.StatusGatewayTimeout)
		return
	}

	runID := rand.Text()
	run := s.hub.StartRun(runID)
	s.mu.Lock()
	s.inFlight[runID] = struct{}{}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.inFlight, runID)
		s.mu.Unlock()
	}()
	ctx := timeline.WithRunID(r.Context(), runID)
	if limit := knobs.RequestTimeout.Std(); limit > 0 {
		// The server's own deadline for the run. Every layer below sees it through ctx, and records this
		// cause when it fires.
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeoutCause(ctx, limit,
			fmt.Errorf("%w: the server allows %s per run", ErrRequestTimeout, limit))
		defer cancel()
	}
	if hasDeadline {
		// The client's deadline, sent across the process boundary. With it the server stops at the moment
		// the client gives up, knows why, and no longer depends on the hang-up reaching it.
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadlineCause(ctx, deadline,
			fmt.Errorf("%w: %s, %s from the start of the run", ErrClientDeadline, DeadlineHeader,
				time.Until(deadline).Round(time.Millisecond)))
		defer cancel()
	}
	s.hub.Emit(ctx, timeline.Event{Layer: timeline.LayerHTTP, Kind: timeline.KindStart, Message: "scenario " + sc.Name})

	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("X-Run-Id", runID)
	w.WriteHeader(http.StatusOK)
	stream := &lineWriter{enc: json.NewEncoder(w), rc: http.NewResponseController(w), run: run}
	stream.flush()

	type outcome struct {
		report report.Report
		err    error
	}
	genCtx := ctx
	switch knobs.ModeAt(scenario.BoundaryHTTPApp) {
	case scenario.ModeNewRoot:
		var cancel context.CancelFunc
		genCtx, cancel = withTimeoutOnNewRoot(ctx)
		defer cancel()
	case scenario.ModeDerivedTimeout:
		// Derived from ctx, the added timeout can only shorten what the caller allows, never extend it.
		var cancel context.CancelFunc
		genCtx, cancel = context.WithTimeout(ctx, appCallTimeout)
		defer cancel()
	}
	done := make(chan outcome, 1)
	go func() {
		rep, err := s.gen.Generate(genCtx, report.Request{RunID: runID, CustomerID: body.CustomerID, Knobs: knobs})
		done <- outcome{rep, err}
	}()

	clientGone := r.Context().Done()
	for {
		changed := stream.writeNewEvents()
		select {
		case <-changed:
		case out := <-done:
			s.hub.EmitOutcome(ctx, timeline.LayerHTTP, "", out.err)
			run.End()
			s.hub.Emit(ctx, timeline.Event{Layer: timeline.LayerHTTP, Kind: timeline.KindFinished})
			stream.writeNewEvents()
			stream.writeResult(ctx, out.report, out.err)
			return
		case <-clientGone:
			if errors.Is(context.Cause(r.Context()), ErrServerShutdown) {
				// The server cancelled this request, not the client: the client is still listening. The run
				// sees the cancellation through ctx; keep streaming and tell the client how it ended.
				clientGone = nil
				continue
			}
			s.hub.Emit(ctx, timeline.Event{Layer: timeline.LayerHTTP, Kind: timeline.KindCancelled,
				Err: ctx.Err().Error(), Message: "client closed the connection"})
			run.End()
			// The run's goroutine belongs to this handler: wait for it, however long it takes to notice.
			<-done
			s.hub.Emit(ctx, timeline.Event{Layer: timeline.LayerHTTP, Kind: timeline.KindFinished,
				Message: "all work stopped after the client left"})
			return
		}
	}
}

// clientDeadline reads the client's deadline from the DeadlineHeader, if it sent one.
func clientDeadline(r *http.Request) (time.Time, bool, error) {
	h := r.Header.Get(DeadlineHeader)
	if h == "" {
		return time.Time{}, false, nil
	}
	d, err := time.Parse(time.RFC3339Nano, h)
	if err != nil {
		return time.Time{}, false, fmt.Errorf("invalid %s: %w", DeadlineHeader, err)
	}
	return d, true, nil
}

// lineWriter writes a run's stream, remembering how many of its events have been sent.
type lineWriter struct {
	enc  *json.Encoder
	rc   *http.ResponseController
	run  *timeline.Run
	sent int
}

// writeNewEvents sends the events recorded since the last call and returns a channel that is closed when
// more arrive.
func (l *lineWriter) writeNewEvents() <-chan struct{} {
	events, changed := l.run.Since(l.sent)
	for i := range events {
		l.write(RunLine{Type: "event", Event: &events[i]})
	}
	l.sent += len(events)
	l.flush()
	return changed
}

func (l *lineWriter) writeResult(ctx context.Context, rep report.Report, err error) {
	line := RunLine{Type: "result"}
	if err == nil {
		line.Report = &rep
	} else {
		line.Error = err.Error()
		if cause := context.Cause(ctx); cause != nil && !errors.Is(cause, ctx.Err()) {
			line.Cause = cause.Error()
		}
	}
	l.write(line)
	l.flush()
}

// write ignores errors: they only mean the client has gone, which the handler learns from its context.
func (l *lineWriter) write(line RunLine) { _ = l.enc.Encode(line) }

func (l *lineWriter) flush() { _ = l.rc.Flush() }
