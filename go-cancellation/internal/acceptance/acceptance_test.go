// Package acceptance runs every scenario in the catalog through the real server, app layer and Postgres
// store, and checks that the run did what the scenario's Expect says. The catalog is the acceptance suite:
// adding a scenario adds a test.
package acceptance_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/grocky/demos/go-cancellation/internal/client"
	"github.com/grocky/demos/go-cancellation/internal/load"
	"github.com/grocky/demos/go-cancellation/internal/report"
	"github.com/grocky/demos/go-cancellation/internal/scenario"
	"github.com/grocky/demos/go-cancellation/internal/scoring"
	"github.com/grocky/demos/go-cancellation/internal/store"
	"github.com/grocky/demos/go-cancellation/internal/timeline"
	"github.com/grocky/demos/go-cancellation/internal/web"
)

func TestScenarios(t *testing.T) {
	t.Parallel()
	dbURL := os.Getenv("CANCELDEMO_TEST_DATABASE_URL")
	if dbURL == "" {
		t.Skip("CANCELDEMO_TEST_DATABASE_URL not set; run `make test-integration`")
	}

	for _, sc := range scenario.Catalog() {
		t.Run(sc.Name, func(t *testing.T) {
			t.Parallel()
			st, svc, hub, c := startServer(t, dbURL, store.Options{ApplicationName: "canceldemo-acceptance-" + sc.Name})

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if after := sc.Knobs.ClientCancelAfter.Std(); after > 0 {
				time.AfterFunc(after, cancel)
			}
			if timeout := sc.Knobs.ClientTimeout.Std(); timeout > 0 {
				var cancelTimeout context.CancelFunc
				ctx, cancelTimeout = context.WithTimeout(ctx, timeout)
				defer cancelTimeout()
			}

			shutdownErr := make(chan error, 1)
			if after := sc.Knobs.ShutdownServerAfter.Std(); after > 0 {
				time.AfterFunc(after, func() { shutdownErr <- c.Shutdown(t.Context()) })
			}

			var result *web.RunLine
			opts := client.RunOptions{PropagateDeadline: sc.Knobs.PropagateDeadline}
			runID, err := c.Run(ctx, web.StartRunRequest{Scenario: sc.Name}, opts, func(l web.RunLine) {
				if l.Type == "result" {
					result = &l
				}
			})
			// Read now: a client timeout that has not fired yet will fire later, after the run is over.
			hungUp := ctx.Err() != nil
			if runID == "" {
				t.Fatalf("Run(%s) did not start: %v", sc.Name, err)
			}
			if hungUp {
				checkOutliveClient(t, sc.Expect, st)
			}

			if sc.Knobs.ShutdownServerAfter > 0 {
				if err := <-shutdownErr; err != nil {
					t.Fatalf("Shutdown() error = %v", err)
				}
			}
			// Read the timeline from the hub, not the API: after a shutdown there is no server to ask.
			waitForFinish(t, hub, runID)
			// Background work the run started may still be going: its owner waits for it.
			svc.Wait()
			// Scoring the run stopped waiting for may also still be going.
			checkScoringLeftBehind(t, sc.Expect, svc)
			events, _ := mustRun(t, hub, runID).Since(0)

			checkOutcome(t, sc.Expect, result, hungUp)
			checkSteps(t, sc.Expect, events)
			checkOrphanedWork(t, sc.Expect, events)
			checkNothingLeftRunning(t, st)
			checkSaved(t, sc.Expect, st, runID)
			checkAudited(t, st, runID, events, hungUp)
			checkCleanedUp(t, sc.Expect, events)
			checkNotified(t, sc.Expect, st, runID)
			if sc.Knobs.ShutdownServerAfter > 0 {
				checkDrainedBeforeCancelling(t, events)
			}
		})
	}
}

// drainTimeout is how long each scenario's server lets runs in flight finish when it shuts down.
const drainTimeout = time.Second

// startServer serves the real layers the way `canceldemo serve --allow-shutdown` does. Give each test's
// store its own ApplicationName, so its pg_stat_activity checks only see its own queries.
func startServer(t *testing.T, dbURL string, opts store.Options) (*store.Store, *report.Service, *timeline.Hub, *client.Client) {
	t.Helper()
	hub := timeline.NewHub(100)
	st, err := store.Open(t.Context(), dbURL, opts, hub)
	if err != nil {
		t.Fatalf("store.Open() error = %v", err)
	}
	t.Cleanup(func() { st.Close() })

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen() error = %v", err)
	}
	svc := report.NewService(st, scoring.Scorer{}, hub)
	ws := web.NewServer(svc, st, hub, slog.New(slog.DiscardHandler))
	ctx, stop := context.WithCancel(t.Context())
	served := make(chan error, 1)
	go func() { served <- ws.Serve(ctx, l, web.ServeOptions{DrainTimeout: drainTimeout, AllowShutdown: true}) }()
	t.Cleanup(func() {
		stop()
		if err := <-served; err != nil {
			t.Errorf("Serve() error = %v", err)
		}
	})
	return st, svc, hub, client.New("http://"+l.Addr().String(), &http.Client{})
}

func mustRun(t *testing.T, hub *timeline.Hub, runID string) *timeline.Run {
	t.Helper()
	run, ok := hub.Run(runID)
	if !ok {
		t.Fatalf("hub has no run %s", runID)
	}
	return run
}

// waitForFinish waits for the run's finished event: the request is over. Background work it started may
// still report afterwards.
func waitForFinish(t *testing.T, hub *timeline.Hub, runID string) {
	t.Helper()
	run := mustRun(t, hub, runID)
	timeout := time.After(30 * time.Second)
	for {
		events, changed := run.Since(0)
		if slices.ContainsFunc(events, func(e timeline.Event) bool {
			return e.Layer == timeline.LayerHTTP && e.Kind == timeline.KindFinished
		}) {
			return
		}
		select {
		case <-changed:
		case <-timeout:
			t.Fatalf("run %s not finished after 30s: %+v", runID, events)
		}
	}
}

// checkDrainedBeforeCancelling confirms a shutdown went through both phases: the run was told the server
// was draining, and was cancelled only after the drain timeout.
func checkDrainedBeforeCancelling(t *testing.T, events []timeline.Event) {
	t.Helper()
	var drainedAt, cancelledAt time.Duration = -1, -1
	for _, e := range events {
		if e.Layer == timeline.LayerHTTP && e.Kind == timeline.KindInfo && strings.Contains(e.Message, "draining") && drainedAt < 0 {
			drainedAt = e.Elapsed
		}
		if e.Layer == timeline.LayerApp && e.Kind == timeline.KindCancelled && cancelledAt < 0 {
			cancelledAt = e.Elapsed
		}
	}
	if drainedAt < 0 || cancelledAt < 0 || cancelledAt-drainedAt < drainTimeout {
		t.Errorf("draining announced at %v, first step cancelled at %v: want cancelling at least %v after draining starts",
			drainedAt, cancelledAt, drainTimeout)
	}
}

func checkOutcome(t *testing.T, want scenario.Expectation, result *web.RunLine, clientCancelled bool) {
	t.Helper()
	var got scenario.Outcome
	switch {
	case clientCancelled:
		got = scenario.OutcomeClientCancelled
	case result == nil:
		t.Fatalf("stream ended without a result line")
	case result.Error != "":
		got = scenario.OutcomeFailed
	default:
		got = scenario.OutcomeReport
	}
	if got != want.Outcome {
		t.Errorf("outcome = %s (result %+v), want %s", got, result, want.Outcome)
	}
	if got == scenario.OutcomeReport && !slices.Equal(result.Report.Skipped, want.Skipped) {
		t.Errorf("report skipped %v, want %v", result.Report.Skipped, want.Skipped)
	}
	// A run can fail because its context was cancelled (the reason is in the cause) or because a step
	// failed outright (the reason is in the error), so look in both.
	if got == scenario.OutcomeFailed && !strings.Contains(result.Error+" "+result.Cause, want.Cause) {
		t.Errorf("result error %q, cause %q: want one to contain %q", result.Error, result.Cause, want.Cause)
	}
}

// checkSteps compares how each app-layer step ended with the expectation. The audit is checked on its own,
// by checkAudited: every run has one.
func checkSteps(t *testing.T, want scenario.Expectation, events []timeline.Event) {
	t.Helper()
	var done, cancelled, failed []scenario.Step
	for _, e := range events {
		if e.Layer != timeline.LayerApp || e.Step == string(scenario.StepAudit) {
			continue
		}
		switch e.Kind {
		case timeline.KindDone:
			done = append(done, scenario.Step(e.Step))
		case timeline.KindError:
			failed = append(failed, scenario.Step(e.Step))
		case timeline.KindCancelled:
			cancelled = append(cancelled, scenario.Step(e.Step))
			if !strings.Contains(e.Cause, want.Cause) {
				t.Errorf("%s cancelled with cause %q, want it to contain %q", e.Step, e.Cause, want.Cause)
			}
		}
	}
	if !sameSteps(done, want.Done) {
		t.Errorf("steps done = %v, want %v", done, want.Done)
	}
	if !sameSteps(cancelled, want.Cancelled) {
		t.Errorf("steps cancelled = %v, want %v", cancelled, want.Cancelled)
	}
	if !sameSteps(failed, want.Failed) {
		t.Errorf("steps failed = %v, want %v", failed, want.Failed)
	}
}

// checkOrphanedWork confirms the run left orphaned work if, and only if, its scenario shows a mistake that
// should.
func checkOrphanedWork(t *testing.T, want scenario.Expectation, events []timeline.Event) {
	t.Helper()
	var orphaned []timeline.Event
	for _, e := range events {
		if e.Orphaned {
			orphaned = append(orphaned, e)
		}
	}
	if want.Orphaned && len(orphaned) == 0 {
		t.Errorf("no orphaned work, want some: the scenario's mistake should leave work running for nobody")
	}
	if !want.Orphaned {
		for _, e := range orphaned {
			t.Errorf("orphaned work: %+v", e)
		}
	}
}

// outliveClientAfter is how long after the client hangs up the suite looks for queries still running. A
// cancelled query is gone well within it: Postgres acts on a cancel request in about 100ms.
const outliveClientAfter = 300 * time.Millisecond

// checkOutliveClient looks at Postgres shortly after the client hung up and compares the steps whose
// queries are still running with the expectation.
func checkOutliveClient(t *testing.T, want scenario.Expectation, st *store.Store) {
	t.Helper()
	time.Sleep(outliveClientAfter)
	active, err := st.Activity(t.Context())
	if err != nil {
		t.Fatalf("Activity() error = %v", err)
	}
	var steps []scenario.Step
	for _, q := range active {
		if q.Step != string(scenario.StepAudit) {
			steps = append(steps, scenario.Step(q.Step))
		}
	}
	if !sameSteps(steps, want.OutliveClient) {
		t.Errorf("queries still running %v after the client hung up: %v, want %v", outliveClientAfter, steps, want.OutliveClient)
	}
}

// checkNothingLeftRunning confirms that once a run has finished, none of its queries are still running on
// the Postgres server.
func checkNothingLeftRunning(t *testing.T, st *store.Store) {
	t.Helper()
	active, err := st.Activity(t.Context())
	if err != nil {
		t.Fatalf("Activity() error = %v", err)
	}
	if len(active) > 0 {
		t.Errorf("queries still running on Postgres after the run finished: %+v", active)
	}
}

// checkSaved confirms the run's report is in the database if it should be, and that not a single row of it
// is if it should not.
func checkSaved(t *testing.T, want scenario.Expectation, st *store.Store, runID string) {
	t.Helper()
	rows, err := st.ReportRows(t.Context(), runID)
	if err != nil {
		t.Fatalf("ReportRows(%s) error = %v", runID, err)
	}
	if want.Saved && rows == 0 {
		t.Errorf("no report rows saved for run %s, want the report saved", runID)
	}
	if !want.Saved && rows > 0 {
		t.Errorf("%d report rows saved for run %s, want none", rows, runID)
	}
}

// checkAudited confirms the run wrote exactly one audit entry, however it ended, and that the audit ran as
// detached work: cut off from the run's cancellation on purpose. If the client hung up, the audit must have
// finished after the server saw it go.
func checkAudited(t *testing.T, st *store.Store, runID string, events []timeline.Event, clientCancelled bool) {
	t.Helper()
	entries, err := st.AuditEntries(t.Context(), runID)
	if err != nil {
		t.Fatalf("AuditEntries(%s) error = %v", runID, err)
	}
	if len(entries) != 1 {
		t.Errorf("run %s has %d audit entries, want 1: %+v", runID, len(entries), entries)
	}
	clientLeft, audited := -1, -1
	for i, e := range events {
		if e.Step == string(scenario.StepAudit) && !e.Detached {
			t.Errorf("audit event not marked detached: %+v", e)
		}
		switch {
		case e.Layer == timeline.LayerHTTP && e.Kind == timeline.KindCancelled:
			clientLeft = i
		case e.Layer == timeline.LayerApp && e.Step == string(scenario.StepAudit) && e.Kind == timeline.KindDone:
			audited = i
		}
	}
	if clientCancelled && (clientLeft < 0 || audited < clientLeft) {
		t.Errorf("audit finished at event %d, the server saw the client leave at event %d: want the audit after", audited, clientLeft)
	}
}

// checkCleanedUp confirms the AfterFunc cleanup ran exactly once if the run was cancelled, and not at all
// otherwise.
func checkCleanedUp(t *testing.T, want scenario.Expectation, events []timeline.Event) {
	t.Helper()
	n := 0
	for _, e := range events {
		if e.Step == string(scenario.StepCleanup) {
			n++
		}
	}
	wantN := 0
	if want.CleanedUp {
		wantN = 1
	}
	if n != wantN {
		t.Errorf("AfterFunc cleanup ran %d times, want %d", n, wantN)
	}
}

// checkNotified confirms the customer was notified if, and only if, the scenario says so.
func checkNotified(t *testing.T, want scenario.Expectation, st *store.Store, runID string) {
	t.Helper()
	sent, err := st.Notifications(t.Context(), runID)
	if err != nil {
		t.Fatalf("Notifications(%s) error = %v", runID, err)
	}
	if want.Notified != (sent == 1) {
		t.Errorf("run %s sent %d notifications, want notified: %v", runID, sent, want.Notified)
	}
}

// checkScoringLeftBehind waits for any scoring the run left running to end, then checks that its goroutine
// exited, or for a leaking scenario, that it never does.
func checkScoringLeftBehind(t *testing.T, want scenario.Expectation, svc *report.Service) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for svc.Scoring().Busy > 0 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if busy := svc.Scoring().Busy; busy > 0 {
		t.Fatalf("%d scorings still busy 10s after the run, want them over", busy)
	}
	// A goroutine that can exit does so as soon as its scoring ends; give it a moment.
	deadline = time.Now().Add(500 * time.Millisecond)
	for svc.Scoring().Goroutines > 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	wantLeft := 0
	if want.LeaksGoroutine {
		wantLeft = 1
	}
	if got := svc.Scoring().Goroutines; got != wantLeft {
		t.Errorf("scoring goroutines left once scoring is over = %d, want %d", got, wantLeft)
	}
}

func sameSteps(a, b []scenario.Step) bool {
	a, b = slices.Clone(a), slices.Clone(b)
	slices.Sort(a)
	slices.Sort(b)
	return slices.Equal(a, b)
}

// TestPoolExhaustion is the pool-exhaustion scenario: a burst of runs that all hang up at once, on a server
// with a 5-connection pool, and a healthy probe run alongside. When the burst's work is cancelled, the pool
// frees within milliseconds and the probe stays fast. When the context is dropped, the burst's queries run
// on for nobody, holding the connections the probe waits for.
func TestPoolExhaustion(t *testing.T) {
	t.Parallel()
	dbURL := os.Getenv("CANCELDEMO_TEST_DATABASE_URL")
	if dbURL == "" {
		t.Skip("CANCELDEMO_TEST_DATABASE_URL not set; run `make test-integration`")
	}
	tests := []struct {
		load     string
		wantSlow bool // whether a probe after the burst is held up by it
	}{
		{load: "client-abort"},
		{load: "dropped-context", wantSlow: true},
	}
	for _, tc := range tests {
		t.Run(tc.load, func(t *testing.T) {
			t.Parallel()
			st, _, _, c := startServer(t, dbURL, store.Options{ApplicationName: "canceldemo-acceptance-pool-" + tc.load, MaxOpenConns: 5})
			cfg := load.Config{
				// The same burst for both: only how the context is handled differs.
				Scenario:    tc.load,
				Knobs:       json.RawMessage(`{"delays": {"load-customer": "100ms", "orders": "1s", "payments": "1s", "recommendations": "1s"}}`),
				Concurrency: 6,
				CancelAfter: 300 * time.Millisecond,
				Probe:       "happy-path",
				ProbeKnobs:  noDelays,
				ProbeEvery:  500 * time.Millisecond,
				Duration:    1500 * time.Millisecond,
			}
			var slowest time.Duration
			err := load.Run(t.Context(), c, cfg, func(p load.Probe) {
				t.Logf("probe %+v", p)
				if p.Err != nil {
					t.Errorf("probe %+v failed, want every probe to succeed, however slowly", p)
				}
				if !p.Baseline {
					slowest = max(slowest, p.Latency)
				}
			})
			if err != nil {
				t.Fatalf("load.Run() error = %v", err)
			}

			if slow := slowest >= time.Second; slow != tc.wantSlow {
				t.Errorf("slowest probe after the burst took %s, want slow (1s or more): %v", slowest, tc.wantSlow)
			}
			if waited := st.PoolStats().WaitCount > 0; tc.wantSlow && !waited {
				t.Errorf("pool wait count = 0, want runs to have waited for a connection")
			}
		})
	}
}

// noDelays overrides every query delay of happy-path to zero, so a probe's latency is time spent waiting
// rather than time the scenario asks for.
var noDelays = json.RawMessage(`{"delays": {"load-customer": "0s", "orders": "0s", "payments": "0s", "recommendations": "0s", "save-report": "0s", "audit": "0s", "notify": "0s"}}`)
