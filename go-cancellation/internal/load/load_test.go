package load_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/grocky/demos/go-cancellation/internal/client"
	"github.com/grocky/demos/go-cancellation/internal/load"
	"github.com/grocky/demos/go-cancellation/internal/scenario"
	"github.com/grocky/demos/go-cancellation/internal/web"
)

const probeTakes = 30 * time.Millisecond

// fakeRunner stands in for the server. Load runs last until their client hangs up; probes take probeTakes
// and end with probeErr, if set.
type fakeRunner struct {
	start    time.Time
	probeErr string

	mu       sync.Mutex
	loadRuns []loadRun
}

type loadRun struct {
	req     web.StartRunRequest
	started time.Duration
	hungUp  time.Duration
}

func (f *fakeRunner) Run(ctx context.Context, req web.StartRunRequest, _ client.RunOptions, onLine func(web.RunLine)) (string, error) {
	if req.Scenario == "happy-path" {
		time.Sleep(probeTakes)
		onLine(web.RunLine{Type: "result", Error: f.probeErr})
		return "probe", nil
	}
	started := time.Since(f.start)
	<-ctx.Done()
	f.mu.Lock()
	defer f.mu.Unlock()
	f.loadRuns = append(f.loadRuns, loadRun{req: req, started: started, hungUp: time.Since(f.start)})
	return "load", ctx.Err()
}

func TestRunBurstsThenProbes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := &fakeRunner{start: time.Now()}
		cfg := load.Config{
			Scenario: "dropped-context", Knobs: json.RawMessage(`{"delays": {"orders": "2s"}}`),
			Concurrency: 3, CancelAfter: 500 * time.Millisecond,
			Probe: "happy-path", ProbeEvery: time.Second, Duration: 3 * time.Second,
		}
		var probes []load.Probe
		err := load.Run(t.Context(), r, cfg, func(p load.Probe) { probes = append(probes, p) })
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}

		// The baseline probe runs first, on its own; the burst starts once it is back.
		if len(r.loadRuns) != cfg.Concurrency {
			t.Fatalf("load runs = %d, want %d", len(r.loadRuns), cfg.Concurrency)
		}
		for _, lr := range r.loadRuns {
			if lr.req.Scenario != cfg.Scenario || string(lr.req.Knobs) != string(cfg.Knobs) {
				t.Errorf("load run request = %+v, want scenario %s with knobs %s", lr.req, cfg.Scenario, cfg.Knobs)
			}
			if lr.started != probeTakes || lr.hungUp != probeTakes+cfg.CancelAfter {
				t.Errorf("load run started at %s and hung up at %s, want %s and %s",
					lr.started, lr.hungUp, probeTakes, probeTakes+cfg.CancelAfter)
			}
		}
		want := []load.Probe{
			{Seq: 0, Baseline: true, Latency: probeTakes},
			{Seq: 1, At: time.Second, Latency: probeTakes},
			{Seq: 2, At: 2 * time.Second, Latency: probeTakes},
			{Seq: 3, At: 3 * time.Second, Latency: probeTakes},
		}
		if !slices.Equal(probes, want) {
			t.Errorf("probes = %+v, want %+v", probes, want)
		}
	})
}

func TestRunReportsAProbeThatFailed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := &fakeRunner{start: time.Now(), probeErr: "loading customer 1: boom"}
		cfg := load.Config{Scenario: "client-abort", Concurrency: 1, CancelAfter: time.Second,
			Probe: "happy-path", ProbeEvery: time.Second, Duration: time.Second}
		var probes []load.Probe
		if err := load.Run(t.Context(), r, cfg, func(p load.Probe) { probes = append(probes, p) }); err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		for _, p := range probes {
			if p.Err == nil || p.Err.Error() != "loading customer 1: boom" {
				t.Errorf("probe %+v, want it to report the run's error", p)
			}
		}
	})
}

func TestRunFailsWhenTheLoadCannotStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		errRefused := errors.New("unknown scenario")
		r := refusingRunner{err: errRefused}
		cfg := load.Config{Scenario: "nope", Concurrency: 2, CancelAfter: time.Second,
			Probe: "happy-path", ProbeEvery: time.Second, Duration: time.Second}
		if err := load.Run(t.Context(), r, cfg, func(load.Probe) {}); !errors.Is(err, errRefused) {
			t.Errorf("Run() error = %v, want %v", err, errRefused)
		}
	})
}

// refusingRunner serves probes but refuses to start any other run.
type refusingRunner struct{ err error }

func (r refusingRunner) Run(_ context.Context, req web.StartRunRequest, _ client.RunOptions, onLine func(web.RunLine)) (string, error) {
	if req.Scenario == "happy-path" {
		onLine(web.RunLine{Type: "result"})
		return "probe", nil
	}
	return "", r.err
}

func TestWithoutDelaysZeroesEveryDelayOfTheProbe(t *testing.T) {
	t.Parallel()
	for _, sc := range scenario.Catalog() {
		if sc.Name != "happy-path" {
			continue
		}
		knobs, err := sc.Knobs.WithOverrides(load.WithoutDelays())
		if err != nil {
			t.Fatalf("WithOverrides(WithoutDelays()) error = %v", err)
		}
		for step, d := range knobs.Delays {
			if d != 0 {
				t.Errorf("happy-path with WithoutDelays(): %s delay = %s, want 0", step, d.Std())
			}
		}
		return
	}
	t.Fatal("catalog has no happy-path scenario")
}
