package report_test

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"reflect"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/grocky/demos/go-cancellation/internal/report"
	"github.com/grocky/demos/go-cancellation/internal/scenario"
	"github.com/grocky/demos/go-cancellation/internal/timeline"
)

// fakeStore behaves like a well-behaved database: each call takes q.Delay, or returns early with the
// context's error if the context is cancelled first.
type fakeStore struct {
	err    error                        // returned by LoadCustomer after its delay
	saved  map[string]report.Report     // reports saved, by run ID
	audits map[string]report.AuditEntry // audit entries written, by run ID
	// notified records the runs whose customer was notified. A sync.Map, because notifications are sent from
	// the service's background goroutines.
	notified *sync.Map
}

var (
	ada      = report.Customer{ID: 1, Name: "Ada Lovelace"}
	orders   = []report.Order{{ID: 101, TotalCents: 4200}}
	payments = []report.Payment{{ID: 201, AmountCents: 4200, Method: "card"}}
	products = []report.Product{{ID: 301, Name: "Analytical Engine manual"}}
)

var errInjected = errors.New("injected failure")

// wait takes the query's delay, then fails if the query was asked to.
func wait(ctx context.Context, q report.Query) error {
	select {
	case <-time.After(q.Delay):
	case <-ctx.Done():
		return ctx.Err()
	}
	if q.Fail {
		return errInjected
	}
	return nil
}

func (f fakeStore) LoadCustomer(ctx context.Context, id int64, q report.Query) (report.Customer, error) {
	if err := wait(ctx, q); err != nil {
		return report.Customer{}, err
	}
	if f.err != nil {
		return report.Customer{}, f.err
	}
	return ada, nil
}

func (fakeStore) Orders(ctx context.Context, id int64, q report.Query) ([]report.Order, error) {
	if err := wait(ctx, q); err != nil {
		return nil, err
	}
	return orders, nil
}

func (fakeStore) Payments(ctx context.Context, id int64, q report.Query) ([]report.Payment, error) {
	if err := wait(ctx, q); err != nil {
		return nil, err
	}
	return payments, nil
}

func (fakeStore) Recommendations(ctx context.Context, id int64, q report.Query) ([]report.Product, error) {
	if err := wait(ctx, q); err != nil {
		return nil, err
	}
	return products, nil
}

func (f fakeStore) SaveReport(ctx context.Context, runID string, r report.Report, q report.Query) error {
	if err := wait(ctx, q); err != nil {
		return err
	}
	f.saved[runID] = r
	return nil
}

func (f fakeStore) WriteAudit(ctx context.Context, e report.AuditEntry, q report.Query) error {
	if err := wait(ctx, q); err != nil {
		return err
	}
	f.audits[e.RunID] = e
	return nil
}

func (f fakeStore) Notify(ctx context.Context, runID string, customerID int64, q report.Query) error {
	if err := wait(ctx, q); err != nil {
		return err
	}
	f.notified.Store(runID, true)
	return nil
}

var errBoom = errors.New("boom")

func ms(n int) time.Duration { return time.Duration(n) * time.Millisecond }

func ev(elapsed time.Duration, step scenario.Step, kind timeline.Kind) timeline.Event {
	return timeline.Event{Elapsed: elapsed, Layer: timeline.LayerApp, Step: string(step), Kind: kind}
}

func cancelled(elapsed time.Duration, step scenario.Step, cause string) timeline.Event {
	e := ev(elapsed, step, timeline.KindCancelled)
	e.Err, e.Cause = "context canceled", cause
	return e
}

func timedOut(elapsed time.Duration, step scenario.Step, cause string) timeline.Event {
	e := ev(elapsed, step, timeline.KindCancelled)
	e.Err, e.Cause = "context deadline exceeded", cause
	return e
}

func detached(e timeline.Event) timeline.Event {
	e.Detached = true
	return e
}

// audited is the audit step starting at start and finishing at done, detached from the run's cancellation.
func audited(start, done time.Duration) []timeline.Event {
	return []timeline.Event{
		detached(ev(start, scenario.StepAudit, timeline.KindStart)),
		detached(ev(done, scenario.StepAudit, timeline.KindDone)),
	}
}

// notified is the background notification starting at start and finishing at done, detached from the run.
func notified(start, done time.Duration) []timeline.Event {
	return []timeline.Event{
		detached(ev(start, scenario.StepNotify, timeline.KindStart)),
		detached(ev(done, scenario.StepNotify, timeline.KindDone)),
		backgroundFinished(done),
	}
}

// backgroundFinished marks the end of the background work a run started.
func backgroundFinished(elapsed time.Duration) timeline.Event {
	return detached(timeline.Event{Elapsed: elapsed, Layer: timeline.LayerApp, Kind: timeline.KindFinished,
		Message: "background work finished"})
}

// cleanedUp is the AfterFunc cleanup running at the moment the run is cancelled.
func cleanedUp(elapsed time.Duration, err, cause string) timeline.Event {
	e := detached(ev(elapsed, scenario.StepCleanup, timeline.KindInfo))
	e.Err, e.Cause = err, cause
	e.Message = "context.AfterFunc: ran on cancel, without waiting for the steps in flight"
	return e
}

func TestGenerate(t *testing.T) {
	errClientGone := errors.New("client went away")
	errRequestTimeout := errors.New("request timed out")
	delays := func(load, orders, payments, recs int) map[scenario.Step]scenario.Duration {
		return map[scenario.Step]scenario.Duration{
			scenario.StepLoadCustomer:    scenario.Duration(ms(load)),
			scenario.StepOrders:          scenario.Duration(ms(orders)),
			scenario.StepPayments:        scenario.Duration(ms(payments)),
			scenario.StepRecommendations: scenario.Duration(ms(recs)),
		}
	}

	tests := []struct {
		name          string
		store         fakeStore
		delays        map[scenario.Step]scenario.Duration
		saveDelay     time.Duration // how long saving the report takes
		auditDelay    time.Duration // how long writing the audit entry takes
		auditTimeout  time.Duration // 0 = the service's default
		queryTimeout  time.Duration // per step; 0 = none
		failStep      scenario.Step // this step's query fails after its delay
		propagation   map[scenario.Boundary]scenario.Mode
		cancelAfter   time.Duration // caller cancels; 0 = never
		callerTimeout time.Duration // caller's own deadline, with cause errRequestTimeout; 0 = none
		wantReport    report.Report
		wantErr       error
		wantNotErr    error
		wantAudit     report.AuditOutcome // "" = no audit entry written
		wantEvents    []timeline.Event
	}{
		{
			name:      "loads the customer, gathers the rest in parallel, saves the report, then audits the run",
			delays:    delays(200, 300, 250, 400),
			saveDelay: ms(500),
			wantReport: report.Report{
				Customer: ada, Orders: orders, Payments: payments, Recommendations: products,
			},
			wantAudit: report.AuditOK,
			wantEvents: slices.Concat([]timeline.Event{
				ev(0, scenario.StepLoadCustomer, timeline.KindStart),
				ev(ms(200), scenario.StepLoadCustomer, timeline.KindDone),
				ev(ms(200), scenario.StepOrders, timeline.KindStart),
				ev(ms(200), scenario.StepPayments, timeline.KindStart),
				ev(ms(200), scenario.StepRecommendations, timeline.KindStart),
				ev(ms(450), scenario.StepPayments, timeline.KindDone),
				ev(ms(500), scenario.StepOrders, timeline.KindDone),
				ev(ms(600), scenario.StepRecommendations, timeline.KindDone),
				ev(ms(600), scenario.StepSaveReport, timeline.KindStart),
				ev(ms(1100), scenario.StepSaveReport, timeline.KindDone),
			}, audited(ms(1100), ms(1100)), notified(ms(1100), ms(1100))),
		},
		{
			name:      "a failure loading the customer skips the rest, and is audited",
			store:     fakeStore{err: errBoom},
			delays:    delays(100, 300, 300, 300),
			wantErr:   errBoom,
			wantAudit: report.AuditFailed,
			wantEvents: slices.Concat([]timeline.Event{
				ev(0, scenario.StepLoadCustomer, timeline.KindStart),
				{Elapsed: ms(100), Layer: timeline.LayerApp, Step: string(scenario.StepLoadCustomer), Kind: timeline.KindError, Err: "boom"},
			}, audited(ms(100), ms(100))),
		},
		{
			name:        "cancelling while loading the customer never starts the rest",
			delays:      delays(10_000, 300, 300, 300),
			cancelAfter: ms(1500),
			wantErr:     context.Canceled,
			wantAudit:   report.AuditCancelled,
			wantEvents: slices.Concat([]timeline.Event{
				ev(0, scenario.StepLoadCustomer, timeline.KindStart),
				cleanedUp(ms(1500), "context canceled", "client went away"),
				cancelled(ms(1500), scenario.StepLoadCustomer, "client went away"),
			}, audited(ms(1500), ms(1500))),
		},
		{
			name:        "cancelling during the parallel queries stops all three at once",
			delays:      delays(200, 10_000, 10_000, 10_000),
			cancelAfter: ms(1500),
			wantErr:     context.Canceled,
			wantAudit:   report.AuditCancelled,
			wantEvents: slices.Concat([]timeline.Event{
				ev(0, scenario.StepLoadCustomer, timeline.KindStart),
				ev(ms(200), scenario.StepLoadCustomer, timeline.KindDone),
				ev(ms(200), scenario.StepOrders, timeline.KindStart),
				ev(ms(200), scenario.StepPayments, timeline.KindStart),
				ev(ms(200), scenario.StepRecommendations, timeline.KindStart),
				cleanedUp(ms(1500), "context canceled", "client went away"),
				cancelled(ms(1500), scenario.StepOrders, "client went away"),
				cancelled(ms(1500), scenario.StepPayments, "client went away"),
				cancelled(ms(1500), scenario.StepRecommendations, "client went away"),
			}, audited(ms(1500), ms(1500))),
		},
		{
			name:        "the audit is still written after the caller cancels, taking as long as it needs",
			delays:      delays(200, 10_000, 10_000, 10_000),
			auditDelay:  ms(1000),
			cancelAfter: ms(1500),
			wantErr:     context.Canceled,
			wantAudit:   report.AuditCancelled,
			wantEvents: slices.Concat([]timeline.Event{
				ev(0, scenario.StepLoadCustomer, timeline.KindStart),
				ev(ms(200), scenario.StepLoadCustomer, timeline.KindDone),
				ev(ms(200), scenario.StepOrders, timeline.KindStart),
				ev(ms(200), scenario.StepPayments, timeline.KindStart),
				ev(ms(200), scenario.StepRecommendations, timeline.KindStart),
				cleanedUp(ms(1500), "context canceled", "client went away"),
				cancelled(ms(1500), scenario.StepOrders, "client went away"),
				cancelled(ms(1500), scenario.StepPayments, "client went away"),
				cancelled(ms(1500), scenario.StepRecommendations, "client went away"),
			}, audited(ms(1500), ms(2500))),
		},
		{
			name:         "an audit that hangs is cut off by its own timeout, without failing the run",
			delays:       delays(100, 100, 100, 100),
			auditDelay:   ms(10_000),
			auditTimeout: ms(1000),
			wantReport: report.Report{
				Customer: ada, Orders: orders, Payments: payments, Recommendations: products,
			},
			wantEvents: []timeline.Event{
				ev(0, scenario.StepLoadCustomer, timeline.KindStart),
				ev(ms(100), scenario.StepLoadCustomer, timeline.KindDone),
				ev(ms(100), scenario.StepOrders, timeline.KindStart),
				ev(ms(100), scenario.StepPayments, timeline.KindStart),
				ev(ms(100), scenario.StepRecommendations, timeline.KindStart),
				ev(ms(200), scenario.StepOrders, timeline.KindDone),
				ev(ms(200), scenario.StepPayments, timeline.KindDone),
				ev(ms(200), scenario.StepRecommendations, timeline.KindDone),
				ev(ms(200), scenario.StepSaveReport, timeline.KindStart),
				ev(ms(200), scenario.StepSaveReport, timeline.KindDone),
				detached(ev(ms(200), scenario.StepAudit, timeline.KindStart)),
				detached(timedOut(ms(1200), scenario.StepAudit, "audit timeout: gave up after 1s")),
				detached(ev(ms(1200), scenario.StepNotify, timeline.KindStart)),
				detached(ev(ms(1200), scenario.StepNotify, timeline.KindDone)),
				backgroundFinished(ms(1200)),
			},
		},
		{
			name:        "cancelling while saving the report fails the run and saves nothing",
			delays:      delays(100, 200, 200, 200),
			saveDelay:   ms(5000),
			cancelAfter: ms(1500),
			wantErr:     context.Canceled,
			wantAudit:   report.AuditCancelled,
			wantEvents: slices.Concat([]timeline.Event{
				ev(0, scenario.StepLoadCustomer, timeline.KindStart),
				ev(ms(100), scenario.StepLoadCustomer, timeline.KindDone),
				ev(ms(100), scenario.StepOrders, timeline.KindStart),
				ev(ms(100), scenario.StepPayments, timeline.KindStart),
				ev(ms(100), scenario.StepRecommendations, timeline.KindStart),
				ev(ms(300), scenario.StepOrders, timeline.KindDone),
				ev(ms(300), scenario.StepPayments, timeline.KindDone),
				ev(ms(300), scenario.StepRecommendations, timeline.KindDone),
				ev(ms(300), scenario.StepSaveReport, timeline.KindStart),
				cleanedUp(ms(1500), "context canceled", "client went away"),
				cancelled(ms(1500), scenario.StepSaveReport, "client went away"),
			}, audited(ms(1500), ms(1500))),
		},
		{
			// The mistake: the store is handed a fresh context, so the caller's cancel cannot reach it. The
			// caller gave up at 1s; the work carries on to the end, report saved and all.
			name:        "a context dropped between app and store: cancelling stops nothing",
			delays:      delays(100, 8000, 100, 100),
			propagation: map[scenario.Boundary]scenario.Mode{scenario.BoundaryAppStore: scenario.ModeDrop},
			cancelAfter: ms(1000),
			wantReport: report.Report{
				Customer: ada, Orders: orders, Payments: payments, Recommendations: products,
			},
			wantAudit: report.AuditOK,
			wantEvents: slices.Concat([]timeline.Event{
				ev(0, scenario.StepLoadCustomer, timeline.KindStart),
				ev(ms(100), scenario.StepLoadCustomer, timeline.KindDone),
				ev(ms(100), scenario.StepOrders, timeline.KindStart),
				ev(ms(100), scenario.StepPayments, timeline.KindStart),
				ev(ms(100), scenario.StepRecommendations, timeline.KindStart),
				ev(ms(200), scenario.StepPayments, timeline.KindDone),
				ev(ms(200), scenario.StepRecommendations, timeline.KindDone),
				cleanedUp(ms(1000), "context canceled", "client went away"),
				ev(ms(8100), scenario.StepOrders, timeline.KindDone),
				ev(ms(8100), scenario.StepSaveReport, timeline.KindStart),
				ev(ms(8100), scenario.StepSaveReport, timeline.KindDone),
			}, audited(ms(8100), ms(8100)), notified(ms(8100), ms(8100))),
		},
		{
			// The group's context is cancelled, not the run's: there is nothing for the run's cleanup to do.
			name:      "one parallel query failing cancels the others, with the failure as the cause",
			delays:    delays(100, 10_000, 1000, 10_000),
			failStep:  scenario.StepPayments,
			wantErr:   errInjected,
			wantAudit: report.AuditFailed,
			wantEvents: slices.Concat([]timeline.Event{
				ev(0, scenario.StepLoadCustomer, timeline.KindStart),
				ev(ms(100), scenario.StepLoadCustomer, timeline.KindDone),
				ev(ms(100), scenario.StepOrders, timeline.KindStart),
				ev(ms(100), scenario.StepPayments, timeline.KindStart),
				ev(ms(100), scenario.StepRecommendations, timeline.KindStart),
				{Elapsed: ms(1100), Layer: timeline.LayerApp, Step: string(scenario.StepPayments), Kind: timeline.KindError, Err: "injected failure"},
				cancelled(ms(1100), scenario.StepOrders, "injected failure"),
				cancelled(ms(1100), scenario.StepRecommendations, "injected failure"),
			}, audited(ms(1100), ms(1100))),
		},
		{
			name:         "an optional query that times out is left out, and the rest of the report is kept",
			delays:       delays(100, 200, 150, 3000),
			queryTimeout: ms(500),
			wantReport: report.Report{
				Customer: ada, Orders: orders, Payments: payments,
				Skipped: []scenario.Step{scenario.StepRecommendations},
			},
			wantAudit: report.AuditOK,
			wantEvents: slices.Concat([]timeline.Event{
				ev(0, scenario.StepLoadCustomer, timeline.KindStart),
				ev(ms(100), scenario.StepLoadCustomer, timeline.KindDone),
				ev(ms(100), scenario.StepOrders, timeline.KindStart),
				ev(ms(100), scenario.StepPayments, timeline.KindStart),
				ev(ms(100), scenario.StepRecommendations, timeline.KindStart),
				ev(ms(250), scenario.StepPayments, timeline.KindDone),
				ev(ms(300), scenario.StepOrders, timeline.KindDone),
				timedOut(ms(600), scenario.StepRecommendations, "query timeout: recommendations took longer than 500ms"),
				{Elapsed: ms(600), Layer: timeline.LayerApp, Step: string(scenario.StepRecommendations), Kind: timeline.KindInfo,
					Message: "optional: continuing without it"},
				ev(ms(600), scenario.StepSaveReport, timeline.KindStart),
				ev(ms(600), scenario.StepSaveReport, timeline.KindDone),
			}, audited(ms(600), ms(600)), notified(ms(600), ms(600))),
		},
		{
			name:         "a required query that times out fails the run with the query timeout as the cause",
			delays:       delays(100, 3000, 150, 200),
			queryTimeout: ms(500),
			wantErr:      report.ErrQueryTimeout,
			wantAudit:    report.AuditFailed,
			wantEvents: slices.Concat([]timeline.Event{
				ev(0, scenario.StepLoadCustomer, timeline.KindStart),
				ev(ms(100), scenario.StepLoadCustomer, timeline.KindDone),
				ev(ms(100), scenario.StepOrders, timeline.KindStart),
				ev(ms(100), scenario.StepPayments, timeline.KindStart),
				ev(ms(100), scenario.StepRecommendations, timeline.KindStart),
				ev(ms(250), scenario.StepPayments, timeline.KindDone),
				ev(ms(300), scenario.StepRecommendations, timeline.KindDone),
				timedOut(ms(600), scenario.StepOrders, "query timeout: orders took longer than 500ms"),
			}, audited(ms(600), ms(600))),
		},
		{
			name:          "the caller's deadline firing first is not mistaken for a query timeout",
			delays:        delays(100, 3000, 3000, 3000),
			queryTimeout:  ms(5000),
			callerTimeout: ms(1000),
			wantErr:       context.DeadlineExceeded,
			wantNotErr:    report.ErrQueryTimeout,
			wantAudit:     report.AuditCancelled,
			wantEvents: slices.Concat([]timeline.Event{
				ev(0, scenario.StepLoadCustomer, timeline.KindStart),
				ev(ms(100), scenario.StepLoadCustomer, timeline.KindDone),
				ev(ms(100), scenario.StepOrders, timeline.KindStart),
				ev(ms(100), scenario.StepPayments, timeline.KindStart),
				ev(ms(100), scenario.StepRecommendations, timeline.KindStart),
				cleanedUp(ms(1000), "context deadline exceeded", "request timed out"),
				timedOut(ms(1000), scenario.StepOrders, "request timed out"),
				timedOut(ms(1000), scenario.StepPayments, "request timed out"),
				timedOut(ms(1000), scenario.StepRecommendations, "request timed out"),
			}, audited(ms(1000), ms(1000))),
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				hub := timeline.NewHub(10)
				run := hub.StartRun("run-1")
				ctx, cancel := context.WithCancelCause(timeline.WithRunID(t.Context(), "run-1"))
				defer cancel(nil)
				if tc.cancelAfter > 0 {
					time.AfterFunc(tc.cancelAfter, func() { cancel(errClientGone) })
				}
				if tc.callerTimeout > 0 {
					var cancelTimeout context.CancelFunc
					ctx, cancelTimeout = context.WithTimeoutCause(ctx, tc.callerTimeout, errRequestTimeout)
					defer cancelTimeout()
				}

				st := tc.store
				st.saved = map[string]report.Report{}
				st.audits = map[string]report.AuditEntry{}
				st.notified = &sync.Map{}
				knobDelays := maps.Clone(tc.delays)
				knobDelays[scenario.StepSaveReport] = scenario.Duration(tc.saveDelay)
				knobDelays[scenario.StepAudit] = scenario.Duration(tc.auditDelay)

				svc := report.NewService(st, hub)
				got, err := svc.Generate(ctx, report.Request{RunID: "run-1", CustomerID: 1, Knobs: scenario.Knobs{
					Delays:       knobDelays,
					QueryTimeout: scenario.Duration(tc.queryTimeout),
					AuditTimeout: scenario.Duration(tc.auditTimeout),
					FailStep:     tc.failStep,
					Propagation:  tc.propagation,
				}})
				svc.Wait() // the service owns its background work: wait for it before looking

				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("Generate() error = %v, want %v", err, tc.wantErr)
				}
				if tc.wantNotErr != nil && errors.Is(err, tc.wantNotErr) {
					t.Errorf("Generate() error = %v, want it not to be %v", err, tc.wantNotErr)
				}
				if !reflect.DeepEqual(got, tc.wantReport) {
					t.Errorf("Generate() = %+v, want %+v", got, tc.wantReport)
				}
				wantSaved := map[string]report.Report{}
				if tc.wantErr == nil {
					wantSaved["run-1"] = tc.wantReport
				}
				if !reflect.DeepEqual(st.saved, wantSaved) {
					t.Errorf("saved reports = %+v, want %+v", st.saved, wantSaved)
				}
				assertAudit(t, st.audits, tc.wantAudit, err, context.Cause(ctx))
				if _, got := st.notified.Load("run-1"); got != (tc.wantErr == nil) {
					t.Errorf("customer notified = %v, want %v: only a successful run notifies", got, tc.wantErr == nil)
				}
				assertEvents(t, run, tc.wantEvents)
			})
		})
	}
}

// assertAudit checks the run's audit entry: its outcome, and that it records the error, or for a cancelled
// run the cause.
func assertAudit(t *testing.T, audits map[string]report.AuditEntry, outcome report.AuditOutcome, err, cause error) {
	t.Helper()
	got, ok := audits["run-1"]
	if outcome == "" {
		if ok {
			t.Errorf("audit entry = %+v, want none written", got)
		}
		return
	}
	want := report.AuditEntry{RunID: "run-1", CustomerID: 1, Outcome: outcome}
	switch outcome {
	case report.AuditFailed:
		want.Detail = err.Error()
	case report.AuditCancelled:
		want.Detail = cause.Error()
	}
	if got != want {
		t.Errorf("audit entry = %+v, want %+v", got, want)
	}
}

// assertEvents compares events ignoring the order of events recorded at the same instant, since parallel
// steps record theirs in whatever order the scheduler picks.
func assertEvents(t *testing.T, run *timeline.Run, want []timeline.Event) {
	t.Helper()
	got, _ := run.Since(0)
	for i := range got {
		got[i].RunID = ""
	}
	byTimeThenStep := func(a, b timeline.Event) int {
		return cmp.Or(cmp.Compare(a.Elapsed, b.Elapsed), cmp.Compare(a.Step, b.Step), cmp.Compare(a.Kind, b.Kind))
	}
	slices.SortFunc(got, byTimeThenStep)
	want = slices.Clone(want)
	slices.SortFunc(want, byTimeThenStep)

	if !slices.Equal(got, want) {
		t.Errorf("recorded events:\n%s\nwant:\n%s", format(got), format(want))
	}
}

func format(events []timeline.Event) string {
	var s string
	for _, e := range events {
		s += "  " + e.Elapsed.String() + " " + e.Step + " " + string(e.Kind) + " " + e.Err + " " + e.Cause + " " + e.Message
		if e.Detached {
			s += " (detached)"
		}
		s += "\n"
	}
	return s
}

func TestCleanupDoesNotRunWhenTheContextEndsAfterTheRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hub := timeline.NewHub(10)
		run := hub.StartRun("run-1")
		ctx, cancel := context.WithCancel(timeline.WithRunID(t.Context(), "run-1"))
		st := fakeStore{saved: map[string]report.Report{}, audits: map[string]report.AuditEntry{}, notified: &sync.Map{}}

		svc := report.NewService(st, hub)
		if _, err := svc.Generate(ctx, report.Request{RunID: "run-1", CustomerID: 1}); err != nil {
			t.Fatalf("Generate() error = %v", err)
		}
		svc.Wait()
		// An HTTP server cancels the request context once the handler returns: that is not the run being
		// cancelled, and must not trigger its cleanup.
		cancel()
		synctest.Wait()

		events, _ := run.Since(0)
		for _, e := range events {
			if e.Step == string(scenario.StepCleanup) {
				t.Errorf("cleanup ran after a successful run: %+v", e)
			}
		}
	})
}

func TestBackgroundNotification(t *testing.T) {
	tests := []struct {
		mode         scenario.Mode
		wantNotified bool
		wantEvents   []timeline.Event
	}{
		{
			// Under WithoutCancel with its own timeout, the notification outlives the request.
			mode:         scenario.ModePropagate,
			wantNotified: true,
			wantEvents:   notified(0, ms(1000)),
		},
		{
			// Handed the request's context, it is cancelled the moment the handler returns.
			mode: scenario.ModeRequestCtx,
			wantEvents: []timeline.Event{
				detached(ev(0, scenario.StepNotify, timeline.KindStart)),
				detached(cancelled(0, scenario.StepNotify, "handler returned")),
				backgroundFinished(0),
			},
		},
	}
	for _, tc := range tests {
		t.Run(string(tc.mode), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				hub := timeline.NewHub(10)
				run := hub.StartRun("run-1")
				// The request's context: an HTTP server cancels it once the handler returns.
				ctx, cancel := context.WithCancelCause(timeline.WithRunID(t.Context(), "run-1"))
				st := fakeStore{saved: map[string]report.Report{}, audits: map[string]report.AuditEntry{}, notified: &sync.Map{}}
				svc := report.NewService(st, hub)

				_, err := svc.Generate(ctx, report.Request{RunID: "run-1", CustomerID: 1, Knobs: scenario.Knobs{
					Delays:      map[scenario.Step]scenario.Duration{scenario.StepNotify: scenario.Duration(ms(1000))},
					Propagation: map[scenario.Boundary]scenario.Mode{scenario.BoundaryAppBackground: tc.mode},
				}})
				if err != nil {
					t.Fatalf("Generate() error = %v", err)
				}
				// The start is recorded before Generate returns, so the caller's stream always shows that
				// background work is under way.
				if events, _ := run.Since(0); !slices.ContainsFunc(events, func(e timeline.Event) bool {
					return e.Step == string(scenario.StepNotify) && e.Kind == timeline.KindStart
				}) {
					t.Errorf("events when Generate returned = %+v, want the notification's start among them", events)
				}
				cancel(errors.New("handler returned"))
				svc.Wait()

				if _, got := st.notified.Load("run-1"); got != tc.wantNotified {
					t.Errorf("customer notified = %v, want %v", got, tc.wantNotified)
				}
				var notify []timeline.Event
				events, _ := run.Since(0)
				for _, e := range events {
					if e.Step == string(scenario.StepNotify) || e.Kind == timeline.KindFinished {
						e.RunID = ""
						notify = append(notify, e)
					}
				}
				if !slices.Equal(notify, tc.wantEvents) {
					t.Errorf("notify events:\n%s\nwant:\n%s", format(notify), format(tc.wantEvents))
				}
			})
		})
	}
}
