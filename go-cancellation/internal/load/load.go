// Package load drives the pool-exhaustion demonstration: a burst of concurrent runs that all hang up at
// once, and a healthy probe run at intervals alongside. When the burst's work is cancelled properly, the
// probe barely notices it. When the work carries on after its clients have gone, it holds the database
// connections the probe needs, and the probe's latency shows it.
package load

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/grocky/demos/go-cancellation/internal/client"
	"github.com/grocky/demos/go-cancellation/internal/scenario"
	"github.com/grocky/demos/go-cancellation/internal/web"
)

// Runner runs a scenario on the server, as client.Client does.
type Runner interface {
	Run(ctx context.Context, start web.StartRunRequest, opts client.RunOptions, onLine func(web.RunLine)) (string, error)
}

// Config describes a load run.
type Config struct {
	// Scenario is run Concurrency times at once, with Knobs as overrides. Every run hangs up after
	// CancelAfter.
	Scenario    string
	Knobs       json.RawMessage
	Concurrency int
	CancelAfter time.Duration
	// Probe is run once before the burst, for a baseline, then every ProbeEvery until Duration has passed
	// since the burst started, with ProbeKnobs as overrides.
	Probe      string
	ProbeKnobs json.RawMessage
	ProbeEvery time.Duration
	Duration   time.Duration
}

// Probe is the outcome of one healthy probe.
type Probe struct {
	Seq      int           // the probe's place in the schedule: 0 for the baseline, then 1, 2, ...
	Baseline bool          // run before the burst, to compare with
	At       time.Duration // when it started, since the burst started
	Latency  time.Duration // how long the run took
	Err      error         // why the run failed, if it did
}

// Run runs the load described by cfg against r, and reports each probe to onProbe as it finishes. It
// returns once the probes are over and every run it started has returned. It fails if the burst's runs
// could not be started.
func Run(ctx context.Context, r Runner, cfg Config, onProbe func(Probe)) error {
	var mu sync.Mutex // onProbe is called from the probes' goroutines, one at a time
	report := func(p Probe) {
		mu.Lock()
		defer mu.Unlock()
		onProbe(p)
	}
	report(probe(ctx, r, cfg, Probe{Baseline: true}))

	start := time.Now()
	var wg sync.WaitGroup
	startErrs := make([]error, cfg.Concurrency)
	for i := range cfg.Concurrency {
		wg.Go(func() {
			runCtx, hangUp := context.WithTimeout(ctx, cfg.CancelAfter)
			defer hangUp()
			id, err := r.Run(runCtx, web.StartRunRequest{Scenario: cfg.Scenario, Knobs: cfg.Knobs}, client.RunOptions{}, func(web.RunLine) {})
			if id == "" && err != nil {
				startErrs[i] = err
			}
		})
	}

	ticker := time.NewTicker(cfg.ProbeEvery)
	defer ticker.Stop()
	// Counted rather than timed: on a real clock ticks land a little late, and the last would miss Duration.
probing:
	for seq := 1; seq <= int(cfg.Duration/cfg.ProbeEvery); seq++ {
		select {
		case <-ctx.Done():
			break probing
		case now := <-ticker.C:
			at := now.Sub(start)
			wg.Go(func() { report(probe(ctx, r, cfg, Probe{Seq: seq, At: at})) })
		}
	}
	wg.Wait()
	if err := errors.Join(startErrs...); err != nil {
		return fmt.Errorf("starting %s: %w", cfg.Scenario, err)
	}
	return ctx.Err()
}

// probe runs the healthy probe once and fills in how it went.
func probe(ctx context.Context, r Runner, cfg Config, p Probe) Probe {
	began := time.Now()
	var result web.RunLine
	_, err := r.Run(ctx, web.StartRunRequest{Scenario: cfg.Probe, Knobs: cfg.ProbeKnobs}, client.RunOptions{}, func(l web.RunLine) {
		if l.Type == "result" {
			result = l
		}
	})
	p.Latency = time.Since(began)
	switch {
	case err != nil:
		p.Err = err
	case result.Error != "":
		p.Err = errors.New(result.Error)
	}
	return p
}

// WithoutDelays is knob overrides that set every step's delay to zero, so that a probe's latency is time
// spent waiting for the server rather than time its scenario asks for.
func WithoutDelays() json.RawMessage {
	steps := []scenario.Step{scenario.StepLoadCustomer, scenario.StepOrders, scenario.StepPayments,
		scenario.StepRecommendations, scenario.StepScore, scenario.StepSaveReport, scenario.StepAudit, scenario.StepNotify}
	zero := make([]string, len(steps))
	for i, s := range steps {
		zero[i] = fmt.Sprintf("%q: \"0s\"", s)
	}
	return json.RawMessage(`{"delays": {` + strings.Join(zero, ", ") + `}}`)
}
