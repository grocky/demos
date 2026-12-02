package report_test

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"reflect"
	"slices"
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
	err   error                    // returned by LoadCustomer after its delay
	saved map[string]report.Report // reports saved, by run ID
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

func TestGenerate(t *testing.T) {
	errClientGone := errors.New("client went away")
	delays := func(load, orders, payments, recs int) map[scenario.Step]scenario.Duration {
		return map[scenario.Step]scenario.Duration{
			scenario.StepLoadCustomer:    scenario.Duration(ms(load)),
			scenario.StepOrders:          scenario.Duration(ms(orders)),
			scenario.StepPayments:        scenario.Duration(ms(payments)),
			scenario.StepRecommendations: scenario.Duration(ms(recs)),
		}
	}

	errRequestTimeout := errors.New("request timed out")
	timedOut := func(elapsed time.Duration, step scenario.Step, cause string) timeline.Event {
		e := ev(elapsed, step, timeline.KindCancelled)
		e.Err, e.Cause = "context deadline exceeded", cause
		return e
	}

	tests := []struct {
		name          string
		store         fakeStore
		delays        map[scenario.Step]scenario.Duration
		queryTimeout  time.Duration // per step; 0 = none
		saveDelay     time.Duration // how long saving the report takes
		failStep      scenario.Step // this step's query fails after its delay
		cancelAfter   time.Duration // caller cancels; 0 = never
		callerTimeout time.Duration // caller's own deadline, with cause errRequestTimeout; 0 = none
		wantReport    report.Report
		wantErr       error
		wantNotErr    error
		wantEvents    []timeline.Event
	}{
		{
			name:      "loads the customer, then gathers the rest in parallel",
			delays:    delays(200, 300, 250, 400),
			saveDelay: ms(500),
			wantReport: report.Report{
				Customer: ada, Orders: orders, Payments: payments, Recommendations: products,
			},
			wantEvents: []timeline.Event{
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
			},
		},
		{
			name:    "a failure loading the customer skips the rest",
			store:   fakeStore{err: errBoom},
			delays:  delays(100, 300, 300, 300),
			wantErr: errBoom,
			wantEvents: []timeline.Event{
				ev(0, scenario.StepLoadCustomer, timeline.KindStart),
				{Elapsed: ms(100), Layer: timeline.LayerApp, Step: string(scenario.StepLoadCustomer), Kind: timeline.KindError, Err: "boom"},
			},
		},
		{
			name:        "cancelling while loading the customer never starts the rest",
			delays:      delays(10_000, 300, 300, 300),
			cancelAfter: ms(1500),
			wantErr:     context.Canceled,
			wantEvents: []timeline.Event{
				ev(0, scenario.StepLoadCustomer, timeline.KindStart),
				cancelled(ms(1500), scenario.StepLoadCustomer, "client went away"),
			},
		},
		{
			name:        "cancelling during the parallel queries stops all three at once",
			delays:      delays(200, 10_000, 10_000, 10_000),
			cancelAfter: ms(1500),
			wantErr:     context.Canceled,
			wantEvents: []timeline.Event{
				ev(0, scenario.StepLoadCustomer, timeline.KindStart),
				ev(ms(200), scenario.StepLoadCustomer, timeline.KindDone),
				ev(ms(200), scenario.StepOrders, timeline.KindStart),
				ev(ms(200), scenario.StepPayments, timeline.KindStart),
				ev(ms(200), scenario.StepRecommendations, timeline.KindStart),
				cancelled(ms(1500), scenario.StepOrders, "client went away"),
				cancelled(ms(1500), scenario.StepPayments, "client went away"),
				cancelled(ms(1500), scenario.StepRecommendations, "client went away"),
			},
		},
		{
			name:        "cancelling while saving the report fails the run and saves nothing",
			delays:      delays(100, 200, 200, 200),
			saveDelay:   ms(5000),
			cancelAfter: ms(1500),
			wantErr:     context.Canceled,
			wantEvents: []timeline.Event{
				ev(0, scenario.StepLoadCustomer, timeline.KindStart),
				ev(ms(100), scenario.StepLoadCustomer, timeline.KindDone),
				ev(ms(100), scenario.StepOrders, timeline.KindStart),
				ev(ms(100), scenario.StepPayments, timeline.KindStart),
				ev(ms(100), scenario.StepRecommendations, timeline.KindStart),
				ev(ms(300), scenario.StepOrders, timeline.KindDone),
				ev(ms(300), scenario.StepPayments, timeline.KindDone),
				ev(ms(300), scenario.StepRecommendations, timeline.KindDone),
				ev(ms(300), scenario.StepSaveReport, timeline.KindStart),
				cancelled(ms(1500), scenario.StepSaveReport, "client went away"),
			},
		},
		{
			name:     "one parallel query failing cancels the others, with the failure as the cause",
			delays:   delays(100, 10_000, 1000, 10_000),
			failStep: scenario.StepPayments,
			wantErr:  errInjected,
			wantEvents: []timeline.Event{
				ev(0, scenario.StepLoadCustomer, timeline.KindStart),
				ev(ms(100), scenario.StepLoadCustomer, timeline.KindDone),
				ev(ms(100), scenario.StepOrders, timeline.KindStart),
				ev(ms(100), scenario.StepPayments, timeline.KindStart),
				ev(ms(100), scenario.StepRecommendations, timeline.KindStart),
				{Elapsed: ms(1100), Layer: timeline.LayerApp, Step: string(scenario.StepPayments), Kind: timeline.KindError, Err: "injected failure"},
				cancelled(ms(1100), scenario.StepOrders, "injected failure"),
				cancelled(ms(1100), scenario.StepRecommendations, "injected failure"),
			},
		},
		{
			name:         "an optional query that times out is left out, and the rest of the report is kept",
			delays:       delays(100, 200, 150, 3000),
			queryTimeout: ms(500),
			wantReport: report.Report{
				Customer: ada, Orders: orders, Payments: payments,
				Skipped: []scenario.Step{scenario.StepRecommendations},
			},
			wantEvents: []timeline.Event{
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
			},
		},
		{
			name:         "a required query that times out fails the run with the query timeout as the cause",
			delays:       delays(100, 3000, 150, 200),
			queryTimeout: ms(500),
			wantErr:      report.ErrQueryTimeout,
			wantEvents: []timeline.Event{
				ev(0, scenario.StepLoadCustomer, timeline.KindStart),
				ev(ms(100), scenario.StepLoadCustomer, timeline.KindDone),
				ev(ms(100), scenario.StepOrders, timeline.KindStart),
				ev(ms(100), scenario.StepPayments, timeline.KindStart),
				ev(ms(100), scenario.StepRecommendations, timeline.KindStart),
				ev(ms(250), scenario.StepPayments, timeline.KindDone),
				ev(ms(300), scenario.StepRecommendations, timeline.KindDone),
				timedOut(ms(600), scenario.StepOrders, "query timeout: orders took longer than 500ms"),
			},
		},
		{
			name:          "the caller's deadline firing first is not mistaken for a query timeout",
			delays:        delays(100, 3000, 3000, 3000),
			queryTimeout:  ms(5000),
			callerTimeout: ms(1000),
			wantErr:       context.DeadlineExceeded,
			wantNotErr:    report.ErrQueryTimeout,
			wantEvents: []timeline.Event{
				ev(0, scenario.StepLoadCustomer, timeline.KindStart),
				ev(ms(100), scenario.StepLoadCustomer, timeline.KindDone),
				ev(ms(100), scenario.StepOrders, timeline.KindStart),
				ev(ms(100), scenario.StepPayments, timeline.KindStart),
				ev(ms(100), scenario.StepRecommendations, timeline.KindStart),
				timedOut(ms(1000), scenario.StepOrders, "request timed out"),
				timedOut(ms(1000), scenario.StepPayments, "request timed out"),
				timedOut(ms(1000), scenario.StepRecommendations, "request timed out"),
			},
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
				knobDelays := maps.Clone(tc.delays)
				knobDelays[scenario.StepSaveReport] = scenario.Duration(tc.saveDelay)

				svc := report.NewService(st, hub)
				got, err := svc.Generate(ctx, report.Request{RunID: "run-1", CustomerID: 1, Knobs: scenario.Knobs{
					Delays:       knobDelays,
					QueryTimeout: scenario.Duration(tc.queryTimeout),
					FailStep:     tc.failStep,
				}})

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
				assertEvents(t, run, tc.wantEvents)
			})
		})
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
		s += "  " + e.Elapsed.String() + " " + e.Step + " " + string(e.Kind) + " " + e.Err + " " + e.Cause + " " + e.Message + "\n"
	}
	return s
}
