// Package scoring stands in for a CPU-bound library the app calls while building a report. Score is the
// library as it is often found: no context parameter, so once called it runs to the end whatever happens to
// the caller. ScoreContext is the same algorithm written to be cancelled: it checks ctx between chunks of
// work.
package scoring

import (
	"context"
	"time"
)

// Chunk is how much work ScoreContext does between checks of its context: the longest it can take to stop
// once cancelled.
const Chunk = 10 * time.Millisecond

// Input is what a customer is scored on.
type Input struct {
	OrderTotalsCents []int64
	Payments         int
	// Work is how long scoring keeps the CPU busy, standing in for an expensive model.
	Work time.Duration
}

// Scorer scores customers. The zero value is ready to use.
type Scorer struct{}

// Score scores in. It has no context: nothing can stop it before in.Work is done.
func (Scorer) Score(in Input) int {
	busy(in.Work, func() bool { return false })
	return score(in)
}

// ScoreContext scores in like Score, but stops within one Chunk of ctx being done and returns ctx.Err().
func (Scorer) ScoreContext(ctx context.Context, in Input) (int, error) {
	if !busy(in.Work, func() bool { return ctx.Err() != nil }) {
		return 0, ctx.Err()
	}
	return score(in), nil
}

// busy keeps the CPU busy for work, checking stop between chunks. It reports whether it did all the work.
func busy(work time.Duration, stop func() bool) bool {
	end := time.Now().Add(work)
	for now := time.Now(); now.Before(end); now = time.Now() {
		if stop() {
			return false
		}
		spin(min(Chunk, end.Sub(now)))
	}
	return true
}

// spin burns the CPU for d, the way real CPU-bound work does: no sleeping, no blocking.
func spin(d time.Duration) {
	for end := time.Now().Add(d); time.Now().Before(end); {
	}
}

// score is a loyalty score: a point per whole currency unit spent, ten per payment made.
func score(in Input) int {
	var total int64
	for _, c := range in.OrderTotalsCents {
		total += c
	}
	return int(total/100) + 10*in.Payments
}
