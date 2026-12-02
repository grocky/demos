package timeline_test

import (
	"context"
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

func TestEventsAfterTheRunEndedAreOrphaned(t *testing.T) {
	t.Parallel()
	hub := timeline.NewHub(10)
	run := hub.StartRun("run-1")
	ctx := timeline.WithRunID(t.Context(), "run-1")

	hub.Emit(ctx, timeline.Event{Kind: timeline.KindStart})
	run.End()
	hub.Emit(ctx, timeline.Event{Kind: timeline.KindDone})

	got, _ := run.Since(0)
	if len(got) != 2 {
		t.Fatalf("Since(0) returned %d events, want 2", len(got))
	}
	if got[0].Orphaned {
		t.Errorf("event before End() is orphaned, want not orphaned")
	}
	if !got[1].Orphaned {
		t.Errorf("event after End() is not orphaned, want orphaned")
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
