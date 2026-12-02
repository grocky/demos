package report

import (
	"context"

	"github.com/grocky/demos/go-cancellation/internal/scenario"
	"github.com/grocky/demos/go-cancellation/internal/scoring"
	"github.com/grocky/demos/go-cancellation/internal/timeline"
)

// Scorer scores a customer. Score stands in for a library with no context parameter; ScoreContext is the
// same work written to stop when its context is done.
type Scorer interface {
	Score(in scoring.Input) int
	ScoreContext(ctx context.Context, in scoring.Input) (int, error)
}

// ScoringStats are the gauges that show scoring outliving its caller.
type ScoringStats struct {
	// Busy is how many scorings are running right now, keeping a CPU busy.
	Busy int `json:"busy"`
	// Goroutines is how many goroutines the service started to run scorings it might stop waiting for,
	// and that have not exited yet.
	Goroutines int `json:"goroutines"`
}

// Scoring returns the service's scoring gauges.
func (s *Service) Scoring() ScoringStats {
	return ScoringStats{Busy: int(s.busyScorers.Load()), Goroutines: int(s.scoringGoroutines.Load())}
}

// score runs the scoring step the way req's ScoreMode says.
func (s *Service) score(ctx context.Context, req Request, rep Report) (int, error) {
	step := scenario.StepScore
	s.hub.Emit(ctx, timeline.Event{Layer: timeline.LayerApp, Step: string(step), Kind: timeline.KindStart})
	in := scoring.Input{Payments: len(rep.Payments), Work: req.Knobs.Delays[step].Std()}
	for _, o := range rep.Orders {
		in.OrderTotalsCents = append(in.OrderTotalsCents, o.TotalCents)
	}

	var v int
	var err error
	switch req.Knobs.Scoring() {
	case scenario.ScoreBlocking:
		v = s.scoreBlocking(in)
	case scenario.ScoreAbandon:
		v, err = s.scoreAbandoning(ctx, in, make(chan int, 1))
	case scenario.ScoreAbandonLeaky:
		v, err = s.scoreAbandoningLeaky(ctx, in)
	default:
		// The fix, when you own the code: the scoring checks ctx itself, and stops with its caller.
		s.busyScorers.Add(1)
		v, err = s.scorer.ScoreContext(ctx, in)
		s.busyScorers.Add(-1)
	}
	s.hub.EmitOutcome(ctx, timeline.LayerApp, string(step), err)
	return v, err
}

// scoreAbandoning is the best you can do with a call you cannot cancel: run it in a goroutine and stop
// waiting when ctx is done. The caller is free at once, but the work is not stopped: it runs to the end,
// keeping a CPU busy for nobody. result must be buffered, so the goroutine can deliver its result and exit
// even when nobody is left to receive it.
func (s *Service) scoreAbandoning(ctx context.Context, in scoring.Input, result chan int) (int, error) {
	s.scoringGoroutines.Add(1)
	go func() {
		defer s.scoringGoroutines.Add(-1)
		s.busyScorers.Add(1)
		v := s.scorer.Score(in)
		s.busyScorers.Add(-1)
		if ctx.Err() != nil {
			s.hub.Emit(ctx, timeline.Event{Layer: timeline.LayerApp, Step: string(scenario.StepScore),
				Kind: timeline.KindDone, Message: "finished after the caller stopped waiting"})
		}
		result <- v
	}()
	select {
	case v := <-result:
		return v, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}
