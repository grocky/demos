package web_test

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/grocky/demos/go-cancellation/internal/report"
	"github.com/grocky/demos/go-cancellation/internal/scenario"
	"github.com/grocky/demos/go-cancellation/internal/store"
	"github.com/grocky/demos/go-cancellation/internal/timeline"
	"github.com/grocky/demos/go-cancellation/internal/web"
)

// fakeGenerator stands in for the report service. It emits one app event, then waits for release (if set) or
// for its context to end, and reports the context error it saw on gotErr.
type fakeGenerator struct {
	hub     *timeline.Hub
	release chan struct{} // nil = return immediately after emitting
	gotReq  chan report.Request
	gotErr  chan error
	scoring report.ScoringStats // what Scoring reports
}

func (f *fakeGenerator) Scoring() report.ScoringStats { return f.scoring }

func (f *fakeGenerator) Generate(ctx context.Context, req report.Request) (report.Report, error) {
	f.gotReq <- req
	f.hub.Emit(ctx, timeline.Event{Layer: timeline.LayerApp, Step: "load-customer", Kind: timeline.KindStart})
	if f.release != nil {
		select {
		case <-f.release:
		case <-ctx.Done():
			f.gotErr <- ctx.Err()
			return report.Report{}, ctx.Err()
		}
	}
	f.gotErr <- nil
	return report.Report{Customer: report.Customer{ID: req.CustomerID, Name: "Ada Lovelace"}}, nil
}

// fakeActivity stands in for the store's view of pg_stat_activity and of its connection pool.
type fakeActivity struct {
	queries []store.ActiveQuery
	err     error
	pool    sql.DBStats
}

func (f fakeActivity) Activity(context.Context) ([]store.ActiveQuery, error) { return f.queries, f.err }

func (f fakeActivity) PoolStats() sql.DBStats { return f.pool }

func newTestServer(t *testing.T, release chan struct{}) (*httptest.Server, *fakeGenerator, *timeline.Hub) {
	t.Helper()
	return newTestServerWithGauges(t, release, fakeActivity{}, report.ScoringStats{})
}

// newTestServerWithGauges serves a fake app whose database reports activity, and whose scoring reports
// scoring.
func newTestServerWithGauges(t *testing.T, release chan struct{}, activity fakeActivity, scoring report.ScoringStats) (*httptest.Server, *fakeGenerator, *timeline.Hub) {
	t.Helper()
	hub := timeline.NewHub(10)
	gen := &fakeGenerator{hub: hub, release: release, gotReq: make(chan report.Request, 1), gotErr: make(chan error, 1), scoring: scoring}
	srv := httptest.NewServer(web.NewServer(gen, activity, hub, slog.New(slog.DiscardHandler)).Handler())
	t.Cleanup(srv.Close)
	return srv, gen, hub
}

func TestScenariosListsTheCatalog(t *testing.T) {
	t.Parallel()
	srv, _, _ := newTestServer(t, nil)

	resp, err := srv.Client().Get(srv.URL + "/api/scenarios")
	if err != nil {
		t.Fatalf("GET /api/scenarios error = %v", err)
	}
	defer resp.Body.Close()
	var got []struct{ Name string }
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decoding /api/scenarios: %v", err)
	}
	if len(got) == 0 || got[0].Name != "happy-path" {
		t.Errorf("GET /api/scenarios = %+v, want the catalog starting with happy-path", got)
	}
}

func TestIndexServesTheUI(t *testing.T) {
	t.Parallel()
	srv, _, _ := newTestServer(t, nil)

	resp, err := srv.Client().Get(srv.URL + "/")
	if err != nil {
		t.Fatalf("GET / error = %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "<title>") {
		t.Errorf("GET / = %d %q, want 200 with an HTML page", resp.StatusCode, body)
	}
}

func TestStartRunRejectsBadRequests(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		body string
	}{
		{name: "not json", body: `{`},
		{name: "unknown scenario", body: `{"scenario": "no-such-scenario"}`},
		{name: "unknown knob", body: `{"scenario": "happy-path", "knobs": {"requestTimout": "2s"}}`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv, _, _ := newTestServer(t, nil)
			resp, err := srv.Client().Post(srv.URL+"/api/runs", "application/json", strings.NewReader(tc.body))
			if err != nil {
				t.Fatalf("POST /api/runs error = %v", err)
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusBadRequest {
				t.Errorf("POST /api/runs %s = %d, want %d", tc.body, resp.StatusCode, http.StatusBadRequest)
			}
		})
	}
}

func TestStartRunStreamsEventsThenTheResult(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	srv, gen, _ := newTestServer(t, release)

	resp, err := srv.Client().Post(srv.URL+"/api/runs", "application/json",
		strings.NewReader(`{"scenario": "happy-path", "customerId": 1, "knobs": {"requestTimeout": "3s"}}`))
	if err != nil {
		t.Fatalf("POST /api/runs error = %v", err)
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); ct != "application/x-ndjson" {
		t.Errorf("Content-Type = %q, want application/x-ndjson", ct)
	}
	runID := resp.Header.Get("X-Run-Id")
	if runID == "" {
		t.Errorf("X-Run-Id header is empty, want the run ID")
	}

	req := <-gen.gotReq
	if req.RunID != runID || req.CustomerID != 1 || req.Knobs.RequestTimeout.Std() != 3*time.Second {
		t.Errorf("generator got %+v, want run %s for customer 1 with the requestTimeout override applied", req, runID)
	}

	lines := bufio.NewScanner(resp.Body)
	// The app's start event must arrive while the run is still in progress: events are streamed live.
	sawAppStart := false
	for !sawAppStart && lines.Scan() {
		l := decodeLine(t, lines.Bytes())
		sawAppStart = l.Type == "event" && l.Event.Layer == timeline.LayerApp && l.Event.Kind == timeline.KindStart
	}
	if !sawAppStart {
		t.Fatalf("stream ended before the app's start event (scan error %v)", lines.Err())
	}
	close(release)

	var last web.RunLine
	for lines.Scan() {
		last = decodeLine(t, lines.Bytes())
	}
	if last.Type != "result" || last.Error != "" || last.Report == nil || last.Report.Customer.Name != "Ada Lovelace" {
		t.Errorf("last line = %+v, want a successful result with the report", last)
	}
}

func TestClientDisconnectCancelsTheRun(t *testing.T) {
	t.Parallel()
	srv, gen, hub := newTestServer(t, make(chan struct{})) // never released

	ctx, cancel := context.WithCancel(t.Context())
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/api/runs",
		bytes.NewReader([]byte(`{"scenario": "happy-path"}`)))
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("POST /api/runs error = %v", err)
	}
	runID := resp.Header.Get("X-Run-Id")
	<-gen.gotReq
	cancel() // the client gives up and closes the connection
	resp.Body.Close()

	select {
	case err := <-gen.gotErr:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("generator's context ended with %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("generator's context was not cancelled within 2s of the client disconnecting")
	}

	run, ok := hub.Run(runID)
	if !ok {
		t.Fatalf("run %q not found in the hub", runID)
	}
	waitFor(t, func() bool {
		events, _ := run.Since(0)
		return len(events) > 0 && isFinished(events[len(events)-1])
	}, "the run to finish")
	events, _ := run.Since(0)
	var sawCancel bool
	for _, e := range events {
		sawCancel = sawCancel || (e.Layer == timeline.LayerHTTP && e.Kind == timeline.KindCancelled)
	}
	if !sawCancel {
		t.Errorf("events = %+v, want an http-layer cancelled event", events)
	}
}

func decodeLine(t *testing.T, b []byte) web.RunLine {
	t.Helper()
	var l web.RunLine
	if err := json.Unmarshal(b, &l); err != nil {
		t.Fatalf("decoding stream line %q: %v", b, err)
	}
	return l
}

func waitFor(t *testing.T, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Errorf("timed out waiting for %s", what)
}

func TestRunEventsReturnsTheWholeTimeline(t *testing.T) {
	t.Parallel()
	srv, _, _ := newTestServer(t, nil)

	resp, err := srv.Client().Post(srv.URL+"/api/runs", "application/json", strings.NewReader(`{"scenario": "happy-path"}`))
	if err != nil {
		t.Fatalf("POST /api/runs error = %v", err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	runID := resp.Header.Get("X-Run-Id")

	tests := []struct {
		name       string
		id         string
		wantStatus int
		wantEvents int
	}{
		// http start, app start, http done, http finished
		{name: "known run", id: runID, wantStatus: http.StatusOK, wantEvents: 4},
		{name: "unknown run", id: "no-such-run", wantStatus: http.StatusNotFound},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := srv.Client().Get(srv.URL + "/api/runs/" + tc.id + "/events")
			if err != nil {
				t.Fatalf("GET events error = %v", err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != tc.wantStatus {
				t.Fatalf("GET /api/runs/%s/events = %d, want %d", tc.id, resp.StatusCode, tc.wantStatus)
			}
			if tc.wantStatus != http.StatusOK {
				return
			}
			var events []timeline.Event
			if err := json.NewDecoder(resp.Body).Decode(&events); err != nil {
				t.Fatalf("decoding events: %v", err)
			}
			if len(events) != tc.wantEvents || !isFinished(events[len(events)-1]) {
				t.Errorf("GET /api/runs/%s/events returned %+v, want %d events ending with the http layer's finished event", tc.id, events, tc.wantEvents)
			}
		})
	}
}

func TestDBActivity(t *testing.T) {
	t.Parallel()
	running := []store.ActiveQuery{{PID: 42, Query: "SELECT pg_sleep(10)", Running: 1500 * time.Millisecond}}
	tests := []struct {
		name       string
		activity   fakeActivity
		wantStatus int
		want       []store.ActiveQuery
	}{
		{name: "running queries", activity: fakeActivity{queries: running}, wantStatus: http.StatusOK, want: running},
		{name: "nothing running is an empty list", activity: fakeActivity{}, wantStatus: http.StatusOK, want: []store.ActiveQuery{}},
		{name: "database unavailable", activity: fakeActivity{err: errors.New("connection refused")}, wantStatus: http.StatusServiceUnavailable},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv, _, _ := newTestServerWithGauges(t, nil, tc.activity, report.ScoringStats{})
			resp, err := srv.Client().Get(srv.URL + "/api/db/activity")
			if err != nil {
				t.Fatalf("GET /api/db/activity error = %v", err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != tc.wantStatus {
				t.Fatalf("GET /api/db/activity = %d, want %d", resp.StatusCode, tc.wantStatus)
			}
			if tc.wantStatus != http.StatusOK {
				return
			}
			var got []store.ActiveQuery
			if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
				t.Fatalf("decoding activity: %v", err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("GET /api/db/activity = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestRuntimeReportsGoroutinesScoringAndThePool(t *testing.T) {
	t.Parallel()
	pool := sql.DBStats{OpenConnections: 5, InUse: 4, Idle: 1, WaitCount: 12, WaitDuration: 3 * time.Second}
	scoring := report.ScoringStats{Busy: 2, Goroutines: 3}
	srv, _, _ := newTestServerWithGauges(t, nil, fakeActivity{pool: pool}, scoring)

	resp, err := srv.Client().Get(srv.URL + "/api/runtime")
	if err != nil {
		t.Fatalf("GET /api/runtime error = %v", err)
	}
	defer resp.Body.Close()
	var got web.Runtime
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decoding runtime: %v", err)
	}
	want := web.PoolStats{Open: 5, InUse: 4, Idle: 1, WaitCount: 12, WaitDuration: 3 * time.Second}
	if got.Goroutines == 0 || got.Pool != want || got.Scoring != scoring {
		t.Errorf("GET /api/runtime = %+v, want a goroutine count, scoring %+v and pool %+v", got, scoring, want)
	}
}

func isFinished(e timeline.Event) bool {
	return e.Layer == timeline.LayerHTTP && e.Kind == timeline.KindFinished
}

func TestRequestTimeoutCancelsTheRunWithItsCause(t *testing.T) {
	t.Parallel()
	srv, gen, _ := newTestServer(t, make(chan struct{})) // the generator only returns when its context ends

	resp, err := srv.Client().Post(srv.URL+"/api/runs", "application/json",
		strings.NewReader(`{"scenario": "happy-path", "knobs": {"requestTimeout": "100ms"}}`))
	if err != nil {
		t.Fatalf("POST /api/runs error = %v", err)
	}
	defer resp.Body.Close()

	var last web.RunLine
	lines := bufio.NewScanner(resp.Body)
	for lines.Scan() {
		last = decodeLine(t, lines.Bytes())
	}

	if err := <-gen.gotErr; !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("generator's context ended with %v, want context.DeadlineExceeded", err)
	}
	if last.Type != "result" || last.Error != context.DeadlineExceeded.Error() {
		t.Errorf("result line = %+v, want error %q", last, context.DeadlineExceeded)
	}
	if !strings.HasPrefix(last.Cause, web.ErrRequestTimeout.Error()) || !strings.Contains(last.Cause, "100ms") {
		t.Errorf("result cause = %q, want the request timeout and its limit", last.Cause)
	}
}

func TestRequestDeadlineHeader(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		deadline   func() string
		wantStatus int
	}{
		{name: "malformed", deadline: func() string { return "tomorrow-ish" }, wantStatus: http.StatusBadRequest},
		{name: "already passed", deadline: func() string { return time.Now().Add(-time.Second).Format(time.RFC3339Nano) },
			wantStatus: http.StatusGatewayTimeout},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv, gen, _ := newTestServer(t, nil)
			req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/api/runs",
				strings.NewReader(`{"scenario": "happy-path"}`))
			req.Header.Set("X-Request-Deadline", tc.deadline())
			resp, err := srv.Client().Do(req)
			if err != nil {
				t.Fatalf("POST /api/runs error = %v", err)
			}
			resp.Body.Close()
			if resp.StatusCode != tc.wantStatus {
				t.Errorf("POST /api/runs with X-Request-Deadline %s = %d, want %d", tc.name, resp.StatusCode, tc.wantStatus)
			}
			select {
			case req := <-gen.gotReq:
				t.Errorf("generator started with %+v, want no work done for a rejected deadline", req)
			default:
			}
		})
	}
}

func TestRequestDeadlineHeaderCancelsTheRunWithItsCause(t *testing.T) {
	t.Parallel()
	srv, gen, _ := newTestServer(t, make(chan struct{})) // the generator only returns when its context ends

	req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/api/runs",
		strings.NewReader(`{"scenario": "happy-path"}`))
	req.Header.Set("X-Request-Deadline", time.Now().Add(150*time.Millisecond).Format(time.RFC3339Nano))
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("POST /api/runs error = %v", err)
	}
	defer resp.Body.Close()

	var last web.RunLine
	lines := bufio.NewScanner(resp.Body)
	for lines.Scan() {
		last = decodeLine(t, lines.Bytes())
	}

	if err := <-gen.gotErr; !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("generator's context ended with %v, want context.DeadlineExceeded", err)
	}
	if last.Type != "result" || !strings.HasPrefix(last.Cause, web.ErrClientDeadline.Error()) {
		t.Errorf("result line = %+v, want a result whose cause is the client's deadline", last)
	}
}

func TestTimeoutAroundTheAppCall(t *testing.T) {
	t.Parallel()
	tests := []struct {
		mode    scenario.Mode
		wantErr error // how the generator's context ends; nil = it ran until released
	}{
		// A fresh root severs the chain: the 100ms request timeout never reaches the app.
		{mode: scenario.ModeNewRoot, wantErr: nil},
		// Derived from the request's context, the added timeout can only shorten it.
		{mode: scenario.ModeDerivedTimeout, wantErr: context.DeadlineExceeded},
	}
	for _, tc := range tests {
		t.Run(string(tc.mode), func(t *testing.T) {
			t.Parallel()
			release := make(chan struct{})
			time.AfterFunc(500*time.Millisecond, func() { close(release) })
			srv, gen, _ := newTestServer(t, release)

			body := `{"scenario": "happy-path", "knobs": {"requestTimeout": "100ms", "propagation": {"http-app": "` + string(tc.mode) + `"}}}`
			resp, err := srv.Client().Post(srv.URL+"/api/runs", "application/json", strings.NewReader(body))
			if err != nil {
				t.Fatalf("POST /api/runs error = %v", err)
			}
			defer resp.Body.Close()
			io.Copy(io.Discard, resp.Body)

			if err := <-gen.gotErr; !errors.Is(err, tc.wantErr) {
				t.Errorf("with %s, the generator's context ended with %v, want %v", tc.mode, err, tc.wantErr)
			}
		})
	}
}
