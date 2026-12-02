// Package acceptance runs every scenario in the catalog through the real server, app layer and Postgres
// store, and checks that the run did what the scenario's Expect says. The catalog is the acceptance suite:
// adding a scenario adds a test.
package acceptance_test

import (
	"context"
	"log/slog"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/grocky/demos/go-cancellation/internal/client"
	"github.com/grocky/demos/go-cancellation/internal/report"
	"github.com/grocky/demos/go-cancellation/internal/scenario"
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
			st, c := startServer(t, dbURL, "canceldemo-acceptance-"+sc.Name)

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

			events, err := c.WaitForFinish(t.Context(), runID, 0, 50*time.Millisecond)
			if err != nil {
				t.Fatalf("WaitForFinish(%s) error = %v", runID, err)
			}

			checkOutcome(t, sc.Expect, result, hungUp)
			checkSteps(t, sc.Expect, events)
			checkNoOrphanedWork(t, events)
			checkNothingLeftRunning(t, st)
			checkSaved(t, sc.Expect, st, runID)
			checkAudited(t, st, runID, events, hungUp)
			checkCleanedUp(t, sc.Expect, events)
		})
	}
}

// startServer wires the real layers together behind an HTTP server, with a store whose connections carry
// appName so this scenario's pg_stat_activity checks only see its own queries.
func startServer(t *testing.T, dbURL, appName string) (*store.Store, *client.Client) {
	t.Helper()
	hub := timeline.NewHub(10)
	st, err := store.Open(t.Context(), dbURL, store.Options{ApplicationName: appName}, hub)
	if err != nil {
		t.Fatalf("store.Open() error = %v", err)
	}
	t.Cleanup(func() { st.Close() })

	srv := httptest.NewServer(web.NewServer(report.NewService(st, hub), st, hub, slog.New(slog.DiscardHandler)).Handler())
	t.Cleanup(srv.Close)
	return st, client.New(srv.URL, srv.Client())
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

func checkNoOrphanedWork(t *testing.T, events []timeline.Event) {
	t.Helper()
	for _, e := range events {
		if e.Orphaned {
			t.Errorf("orphaned work: %+v", e)
		}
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

func sameSteps(a, b []scenario.Step) bool {
	a, b = slices.Clone(a), slices.Clone(b)
	slices.Sort(a)
	slices.Sort(b)
	return slices.Equal(a, b)
}
