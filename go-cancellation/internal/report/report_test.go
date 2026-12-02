package report_test

import (
	"context"
	"errors"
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
	customers map[int64]report.Customer
	err       error
}

func (f fakeStore) LoadCustomer(ctx context.Context, id int64, q report.Query) (report.Customer, error) {
	select {
	case <-time.After(q.Delay):
	case <-ctx.Done():
		return report.Customer{}, ctx.Err()
	}
	if f.err != nil {
		return report.Customer{}, f.err
	}
	return f.customers[id], nil
}

var errBoom = errors.New("boom")

func TestGenerate(t *testing.T) {
	ada := report.Customer{ID: 1, Name: "Ada Lovelace"}
	errClientGone := errors.New("client went away")

	tests := []struct {
		name        string
		store       fakeStore
		delay       time.Duration
		cancelAfter time.Duration // 0 = never cancel
		wantReport  report.Report
		wantErr     error
		wantEvents  []timeline.Event
	}{
		{
			name:       "loads the customer",
			store:      fakeStore{customers: map[int64]report.Customer{1: ada}},
			delay:      200 * time.Millisecond,
			wantReport: report.Report{Customer: ada},
			wantEvents: []timeline.Event{
				{Elapsed: 0, Layer: timeline.LayerApp, Step: "load-customer", Kind: timeline.KindStart},
				{Elapsed: 200 * time.Millisecond, Layer: timeline.LayerApp, Step: "load-customer", Kind: timeline.KindDone},
			},
		},
		{
			name:    "reports a store failure",
			store:   fakeStore{err: errBoom},
			delay:   100 * time.Millisecond,
			wantErr: errBoom,
			wantEvents: []timeline.Event{
				{Elapsed: 0, Layer: timeline.LayerApp, Step: "load-customer", Kind: timeline.KindStart},
				{Elapsed: 100 * time.Millisecond, Layer: timeline.LayerApp, Step: "load-customer", Kind: timeline.KindError, Err: "boom"},
			},
		},
		{
			name:        "stops when the caller cancels, and records why",
			store:       fakeStore{customers: map[int64]report.Customer{1: ada}},
			delay:       10 * time.Second,
			cancelAfter: 1500 * time.Millisecond,
			wantErr:     context.Canceled,
			wantEvents: []timeline.Event{
				{Elapsed: 0, Layer: timeline.LayerApp, Step: "load-customer", Kind: timeline.KindStart},
				{Elapsed: 1500 * time.Millisecond, Layer: timeline.LayerApp, Step: "load-customer", Kind: timeline.KindCancelled,
					Err: "context canceled", Cause: "client went away"},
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

				svc := report.NewService(tc.store, hub)
				got, err := svc.Generate(ctx, report.Request{
					CustomerID: 1,
					Knobs: scenario.Knobs{Delays: map[scenario.Step]scenario.Duration{
						scenario.StepLoadCustomer: scenario.Duration(tc.delay),
					}},
				})

				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("Generate() error = %v, want %v", err, tc.wantErr)
				}
				if got != tc.wantReport {
					t.Errorf("Generate() = %+v, want %+v", got, tc.wantReport)
				}
				assertEvents(t, run, tc.wantEvents)
			})
		})
	}
}

func assertEvents(t *testing.T, run *timeline.Run, want []timeline.Event) {
	t.Helper()
	got, _ := run.Since(0)
	if len(got) != len(want) {
		t.Fatalf("recorded %d events, want %d:\n got: %+v\nwant: %+v", len(got), len(want), got, want)
	}
	for i := range want {
		w := want[i]
		w.RunID = got[i].RunID
		if got[i] != w {
			t.Errorf("event %d = %+v, want %+v", i, got[i], w)
		}
	}
}
