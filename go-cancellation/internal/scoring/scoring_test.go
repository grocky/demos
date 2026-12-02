package scoring_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/grocky/demos/go-cancellation/internal/scoring"
)

func TestScoreAndScoreContextAgree(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		in   scoring.Input
	}{
		{name: "no history", in: scoring.Input{}},
		{name: "orders and payments", in: scoring.Input{OrderTotalsCents: []int64{12_000, 4_550}, Payments: 2}},
		{name: "with work to do", in: scoring.Input{OrderTotalsCents: []int64{900}, Payments: 1, Work: 30 * time.Millisecond}},
	}
	var sc scoring.Scorer
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			want := sc.Score(tc.in)
			got, err := sc.ScoreContext(t.Context(), tc.in)
			if err != nil || got != want {
				t.Errorf("ScoreContext(%+v) = %d, %v, want %d, nil: the same as Score", tc.in, got, err, want)
			}
		})
	}
}

func TestScoreTakesItsWork(t *testing.T) {
	t.Parallel()
	var sc scoring.Scorer
	start := time.Now()
	sc.Score(scoring.Input{Work: 100 * time.Millisecond})
	if took := time.Since(start); took < 100*time.Millisecond {
		t.Errorf("Score(work 100ms) took %s, want at least 100ms", took)
	}
}

func TestScoreContextStopsWithinAChunkOfCancel(t *testing.T) {
	t.Parallel()
	var sc scoring.Scorer
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(50*time.Millisecond, cancel)

	start := time.Now()
	_, err := sc.ScoreContext(ctx, scoring.Input{Work: 2 * time.Second})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("ScoreContext() error = %v, want context.Canceled", err)
	}
	// One chunk is about 10ms; leave room for a loaded test machine.
	if took := time.Since(start); took > 50*time.Millisecond+scoring.Chunk+40*time.Millisecond {
		t.Errorf("ScoreContext() returned %s after starting, want within about one chunk of the cancel at 50ms", took)
	}
}
