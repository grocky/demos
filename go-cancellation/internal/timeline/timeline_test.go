package timeline_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/grocky/demos/go-cancellation/internal/timeline"
)

func TestEmitRecordsEventsForTheRunInTheContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hub := timeline.NewHub(10)
		run := hub.StartRun("run-1")
		ctx := timeline.WithRunID(t.Context(), "run-1")

		hub.Emit(ctx, timeline.Event{Layer: timeline.LayerApp, Step: "load-customer", Kind: timeline.KindStart})
		time.Sleep(250 * time.Millisecond)
		hub.Emit(ctx, timeline.Event{Layer: timeline.LayerApp, Step: "load-customer", Kind: timeline.KindDone})

		got, _ := run.Since(0)
		want := []timeline.Event{
			{RunID: "run-1", Elapsed: 0, Layer: timeline.LayerApp, Step: "load-customer", Kind: timeline.KindStart},
			{RunID: "run-1", Elapsed: 250 * time.Millisecond, Layer: timeline.LayerApp, Step: "load-customer", Kind: timeline.KindDone},
		}
		if len(got) != len(want) {
			t.Fatalf("Since(0) returned %d events, want %d: %+v", len(got), len(want), got)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Errorf("event %d = %+v, want %+v", i, got[i], want[i])
			}
		}
	})
}

func TestEmitOutcomeClassifiesHowAStepEnded(t *testing.T) {
	t.Parallel()
	errBoom := errors.New("boom")
	errClientGone := errors.New("client went away")
	errPgCancelled := errors.New("ERROR: canceling statement due to user request (SQLSTATE 57014)")

	tests := []struct {
		name   string
		cancel error // cause to cancel the context with; nil = not cancelled
		err    error // what the step returned
		want   timeline.Event
	}{
		{
			name: "success",
			want: timeline.Event{Layer: timeline.LayerDB, Step: "orders", Kind: timeline.KindDone},
		},
		{
			name: "failure while the context is live",
			err:  errBoom,
			want: timeline.Event{Layer: timeline.LayerDB, Step: "orders", Kind: timeline.KindError, Err: "boom"},
		},
		{
			name:   "cancelled, step returned the context error",
			cancel: errClientGone,
			err:    context.Canceled,
			want: timeline.Event{Layer: timeline.LayerDB, Step: "orders", Kind: timeline.KindCancelled,
				Err: "context canceled", Cause: "client went away"},
		},
		{
			name:   "cancelled, step returned the server's own error",
			cancel: errClientGone,
			err:    errPgCancelled,
			want: timeline.Event{Layer: timeline.LayerDB, Step: "orders", Kind: timeline.KindCancelled,
				Err: "context canceled", Cause: "client went away", Message: errPgCancelled.Error()},
		},
		{
			name:   "cancelled, step wrapped the server's error with the context error",
			cancel: errClientGone,
			err:    fmt.Errorf("%w: %w", context.Canceled, errPgCancelled),
			want: timeline.Event{Layer: timeline.LayerDB, Step: "orders", Kind: timeline.KindCancelled,
				Err: "context canceled", Cause: "client went away", Message: "context canceled: " + errPgCancelled.Error()},
		},
		{
			name:   "cancelled without a cause",
			cancel: context.Canceled,
			err:    context.Canceled,
			want: timeline.Event{Layer: timeline.LayerDB, Step: "orders", Kind: timeline.KindCancelled,
				Err: "context canceled"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			hub := timeline.NewHub(1)
			run := hub.StartRun("run-1")
			ctx, cancel := context.WithCancelCause(timeline.WithRunID(t.Context(), "run-1"))
			defer cancel(nil)
			if tc.cancel != nil {
				cancel(tc.cancel)
			}

			hub.EmitOutcome(ctx, timeline.LayerDB, "orders", tc.err)

			got, _ := run.Since(0)
			if len(got) != 1 {
				t.Fatalf("EmitOutcome recorded %d events, want 1", len(got))
			}
			want := tc.want
			want.RunID, want.Elapsed = "run-1", got[0].Elapsed
			if got[0] != want {
				t.Errorf("EmitOutcome(%v) recorded %+v, want %+v", tc.err, got[0], want)
			}
		})
	}
}

func TestEmitWithoutARunIsIgnored(t *testing.T) {
	t.Parallel()
	hub := timeline.NewHub(10)
	tests := []struct {
		name string
		ctx  context.Context
	}{
		{name: "no run id in context", ctx: t.Context()},
		{name: "unknown run id", ctx: timeline.WithRunID(t.Context(), "missing")},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			hub.Emit(tc.ctx, timeline.Event{Kind: timeline.KindInfo}) // must not panic
		})
	}
}

func TestWorkAfterTheRunEndedIsOrphaned(t *testing.T) {
	t.Parallel()
	tests := []struct {
		kind         timeline.Kind
		wantOrphaned bool
	}{
		// Work that went ahead although nobody was waiting for it any more.
		{kind: timeline.KindStart, wantOrphaned: true},
		{kind: timeline.KindDone, wantOrphaned: true},
		{kind: timeline.KindError, wantOrphaned: true},
		{kind: timeline.KindInfo, wantOrphaned: true},
		// The cancellation landing, and the run stopping: exactly what should happen after the caller leaves.
		{kind: timeline.KindCancelled, wantOrphaned: false},
		{kind: timeline.KindFinished, wantOrphaned: false},
	}
	for _, tc := range tests {
		t.Run(string(tc.kind), func(t *testing.T) {
			t.Parallel()
			hub := timeline.NewHub(10)
			run := hub.StartRun("run-1")
			ctx := timeline.WithRunID(t.Context(), "run-1")

			hub.Emit(ctx, timeline.Event{Kind: tc.kind})
			run.End()
			hub.Emit(ctx, timeline.Event{Kind: tc.kind})

			got, _ := run.Since(0)
			if len(got) != 2 {
				t.Fatalf("Since(0) returned %d events, want 2", len(got))
			}
			if got[0].Orphaned {
				t.Errorf("%s event before End() is orphaned, want not orphaned", tc.kind)
			}
			if got[1].Orphaned != tc.wantOrphaned {
				t.Errorf("%s event after End(): orphaned = %v, want %v", tc.kind, got[1].Orphaned, tc.wantOrphaned)
			}
		})
	}
}

func TestDetachedWorkIsNeverOrphaned(t *testing.T) {
	t.Parallel()
	hub := timeline.NewHub(10)
	run := hub.StartRun("run-1")
	ctx := timeline.WithRunID(t.Context(), "run-1")
	// Work split off with WithoutCancel on purpose, to outlive its caller: it keeps the context's values.
	detached := timeline.WithDetached(context.WithoutCancel(ctx))

	hub.Emit(detached, timeline.Event{Kind: timeline.KindStart})
	run.End()
	hub.Emit(detached, timeline.Event{Kind: timeline.KindDone})
	hub.Emit(ctx, timeline.Event{Kind: timeline.KindDone})

	got, _ := run.Since(0)
	want := []struct{ detached, orphaned bool }{{true, false}, {true, false}, {false, true}}
	if len(got) != len(want) {
		t.Fatalf("Since(0) returned %d events, want %d", len(got), len(want))
	}
	for i, w := range want {
		if got[i].Detached != w.detached || got[i].Orphaned != w.orphaned {
			t.Errorf("event %d: detached = %v, orphaned = %v, want %v, %v", i, got[i].Detached, got[i].Orphaned, w.detached, w.orphaned)
		}
	}
}

func TestTagsCarryARunsIdentityOntoAnUnrelatedContext(t *testing.T) {
	t.Parallel()
	hub := timeline.NewHub(10)
	run := hub.StartRun("run-1")
	ctx, cancel := context.WithCancel(timeline.WithDetached(timeline.WithRunID(t.Context(), "run-1")))
	cancel()

	// A fresh root shares nothing with ctx, cancellation included: only the timeline's tags are carried over.
	other := timeline.WithTagsOf(context.WithoutCancel(t.Context()), ctx)
	if other.Err() != nil {
		t.Errorf("WithTagsOf() context is cancelled: %v, want ctx's cancellation left behind", other.Err())
	}
	hub.Emit(other, timeline.Event{Kind: timeline.KindStart})

	got, _ := run.Since(0)
	if len(got) != 1 || got[0].RunID != "run-1" || !got[0].Detached {
		t.Errorf("events = %+v, want one event for run-1, marked detached", got)
	}
}

func TestSinceSignalsWhenNewEventsArrive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hub := timeline.NewHub(10)
		run := hub.StartRun("run-1")
		ctx := timeline.WithRunID(t.Context(), "run-1")

		events, changed := run.Since(0)
		if len(events) != 0 {
			t.Fatalf("Since(0) on a new run returned %d events, want 0", len(events))
		}

		go hub.Emit(ctx, timeline.Event{Kind: timeline.KindStart})
		<-changed

		events, _ = run.Since(0)
		if len(events) != 1 {
			t.Fatalf("Since(0) after one emit returned %d events, want 1", len(events))
		}
		events, _ = run.Since(1)
		if len(events) != 0 {
			t.Errorf("Since(1) after one emit returned %d events, want 0", len(events))
		}
	})
}

func TestHubKeepsOnlyTheMostRecentRuns(t *testing.T) {
	t.Parallel()
	hub := timeline.NewHub(2)
	for i := range 3 {
		hub.StartRun(fmt.Sprintf("run-%d", i))
	}

	tests := []struct {
		id   string
		want bool
	}{
		{id: "run-0", want: false},
		{id: "run-1", want: true},
		{id: "run-2", want: true},
	}
	for _, tc := range tests {
		if _, ok := hub.Run(tc.id); ok != tc.want {
			t.Errorf("Run(%q) found = %v, want %v", tc.id, ok, tc.want)
		}
	}
}

func TestConcurrentEmitters(t *testing.T) {
	t.Parallel()
	hub := timeline.NewHub(10)
	run := hub.StartRun("run-1")
	ctx := timeline.WithRunID(t.Context(), "run-1")

	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() { hub.Emit(ctx, timeline.Event{Kind: timeline.KindInfo}) })
	}
	wg.Wait()

	if got, _ := run.Since(0); len(got) != 50 {
		t.Errorf("Since(0) after 50 concurrent emits returned %d events, want 50", len(got))
	}
}
