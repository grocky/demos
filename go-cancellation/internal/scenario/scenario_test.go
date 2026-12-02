package scenario_test

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/grocky/demos/go-cancellation/internal/scenario"
)

func TestCatalogIsWellFormed(t *testing.T) {
	t.Parallel()
	seen := map[string]bool{}
	for _, s := range scenario.Catalog() {
		if s.Name == "" || s.Description == "" {
			t.Errorf("scenario %+v: name and description are required", s)
		}
		if s.Expect.Outcome == "" {
			t.Errorf("scenario %q: Expect.Outcome is required, so the acceptance suite can check it", s.Name)
		}
		if seen[s.Name] {
			t.Errorf("scenario name %q is used more than once", s.Name)
		}
		seen[s.Name] = true
	}
	for _, name := range []string{"happy-path", "client-abort", "request-timeout", "query-timeout-fallback", "fan-out-fail-fast", "rollback-on-cancel", "detached-audit", "deadline-not-propagated", "deadline-propagated", "graceful-shutdown", "dropped-context", "non-context-api", "severed-chain", "severed-chain-fixed", "request-ctx-in-background", "uncancellable-step", "abandon-uncancellable", "abandon-leak", "cooperative-step"} {
		if !seen[name] {
			t.Errorf("catalog has no %s scenario", name)
		}
	}
}

func TestClientCancelScenariosCancelWhileWorkIsInFlight(t *testing.T) {
	t.Parallel()
	for _, s := range scenario.Catalog() {
		after := s.Knobs.ClientCancelAfter
		if after == 0 {
			continue
		}
		var total scenario.Duration
		for _, d := range s.Knobs.Delays {
			total += d
		}
		if total <= after {
			t.Errorf("scenario %q cancels at %v but its work only takes %v: nothing would be in flight", s.Name, after.Std(), total.Std())
		}
	}
	if s, ok := scenario.Find("client-abort"); !ok || s.Knobs.ClientCancelAfter == 0 {
		t.Errorf("Find(client-abort) = %+v, %v, want a scenario that cancels from the client", s, ok)
	}
}

func TestFind(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		lookup string
		wantOK bool
	}{
		{name: "known", lookup: "happy-path", wantOK: true},
		{name: "unknown", lookup: "no-such-scenario", wantOK: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, ok := scenario.Find(tc.lookup)
			if ok != tc.wantOK {
				t.Fatalf("Find(%q) found = %v, want %v", tc.lookup, ok, tc.wantOK)
			}
			if ok && got.Name != tc.lookup {
				t.Errorf("Find(%q).Name = %q, want %q", tc.lookup, got.Name, tc.lookup)
			}
		})
	}
}

func TestDurationJSON(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		input   string
		want    time.Duration
		wantErr bool
	}{
		{name: "go duration string", input: `"1.5s"`, want: 1500 * time.Millisecond},
		{name: "milliseconds", input: `"250ms"`, want: 250 * time.Millisecond},
		{name: "zero", input: `"0s"`, want: 0},
		{name: "not a duration", input: `"soon"`, wantErr: true},
		{name: "bare number", input: `1500`, wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var got scenario.Duration
			err := json.Unmarshal([]byte(tc.input), &got)
			if (err != nil) != tc.wantErr {
				t.Fatalf("Unmarshal(%s) error = %v, want error %v", tc.input, err, tc.wantErr)
			}
			if err == nil && got.Std() != tc.want {
				t.Errorf("Unmarshal(%s) = %v, want %v", tc.input, got.Std(), tc.want)
			}
		})
	}

	out, err := json.Marshal(scenario.Duration(1500 * time.Millisecond))
	if err != nil {
		t.Fatalf("Marshal(1.5s) error = %v", err)
	}
	if string(out) != `"1.5s"` {
		t.Errorf("Marshal(1.5s) = %s, want %q", out, "1.5s")
	}
}

func TestKnobsWithOverrides(t *testing.T) {
	t.Parallel()
	base := scenario.Knobs{
		RequestTimeout: scenario.Duration(5 * time.Second),
		Delays: map[scenario.Step]scenario.Duration{
			scenario.StepLoadCustomer: scenario.Duration(100 * time.Millisecond),
		},
	}

	tests := []struct {
		name      string
		overrides string
		want      scenario.Knobs
		wantErr   error
	}{
		{
			name:      "no overrides keeps the preset",
			overrides: ``,
			want:      base,
		},
		{
			name:      "null keeps the preset",
			overrides: `null`,
			want:      base,
		},
		{
			name:      "overrides a scalar and keeps the rest",
			overrides: `{"requestTimeout": "2s"}`,
			want: scenario.Knobs{
				RequestTimeout: scenario.Duration(2 * time.Second),
				Delays:         base.Delays,
			},
		},
		{
			name:      "overrides one delay",
			overrides: `{"delays": {"load-customer": "3s"}}`,
			want: scenario.Knobs{
				RequestTimeout: base.RequestTimeout,
				Delays: map[scenario.Step]scenario.Duration{
					scenario.StepLoadCustomer: scenario.Duration(3 * time.Second),
				},
			},
		},
		{
			name:      "overrides the client-side cancel",
			overrides: `{"clientCancelAfter": "1.5s"}`,
			want: scenario.Knobs{
				RequestTimeout:    base.RequestTimeout,
				Delays:            base.Delays,
				ClientCancelAfter: scenario.Duration(1500 * time.Millisecond),
			},
		},
		{
			name:      "overrides the per-query timeout",
			overrides: `{"queryTimeout": "500ms"}`,
			want: scenario.Knobs{
				RequestTimeout: base.RequestTimeout,
				Delays:         base.Delays,
				QueryTimeout:   scenario.Duration(500 * time.Millisecond),
			},
		},
		{
			name:      "rejects unknown knobs",
			overrides: `{"requestTimout": "2s"}`,
			wantErr:   scenario.ErrInvalidKnobs,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := base.WithOverrides(json.RawMessage(tc.overrides))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("WithOverrides(%s) error = %v, want %v", tc.overrides, err, tc.wantErr)
			}
			if err != nil {
				return
			}
			if got.RequestTimeout != tc.want.RequestTimeout {
				t.Errorf("WithOverrides(%s).RequestTimeout = %v, want %v", tc.overrides, got.RequestTimeout.Std(), tc.want.RequestTimeout.Std())
			}
			if got.QueryTimeout != tc.want.QueryTimeout {
				t.Errorf("WithOverrides(%s).QueryTimeout = %v, want %v", tc.overrides, got.QueryTimeout.Std(), tc.want.QueryTimeout.Std())
			}
			if got.ClientCancelAfter != tc.want.ClientCancelAfter {
				t.Errorf("WithOverrides(%s).ClientCancelAfter = %v, want %v", tc.overrides, got.ClientCancelAfter.Std(), tc.want.ClientCancelAfter.Std())
			}
			if len(got.Delays) != len(tc.want.Delays) {
				t.Fatalf("WithOverrides(%s).Delays = %v, want %v", tc.overrides, got.Delays, tc.want.Delays)
			}
			for step, d := range tc.want.Delays {
				if got.Delays[step] != d {
					t.Errorf("WithOverrides(%s).Delays[%s] = %v, want %v", tc.overrides, step, got.Delays[step].Std(), d.Std())
				}
			}
		})
	}

	if base.Delays[scenario.StepLoadCustomer] != scenario.Duration(100*time.Millisecond) {
		t.Errorf("WithOverrides mutated the preset's delays: %v", base.Delays)
	}
}

func TestPropagationKnob(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		overrides string
		boundary  scenario.Boundary
		want      scenario.Mode
		wantErr   error
	}{
		{name: "propagates by default", overrides: ``, boundary: scenario.BoundaryAppStore, want: scenario.ModePropagate},
		{name: "drop between app and store", overrides: `{"propagation": {"app-store": "drop"}}`,
			boundary: scenario.BoundaryAppStore, want: scenario.ModeDrop},
		{name: "non-context API between store and driver", overrides: `{"propagation": {"store-driver": "no-ctx-api"}}`,
			boundary: scenario.BoundaryStoreDriver, want: scenario.ModeNoCtxAPI},
		{name: "other boundaries keep propagating", overrides: `{"propagation": {"app-store": "drop"}}`,
			boundary: scenario.BoundaryStoreDriver, want: scenario.ModePropagate},
		{name: "a fresh root between handler and app", overrides: `{"propagation": {"http-app": "new-root"}}`,
			boundary: scenario.BoundaryHTTPApp, want: scenario.ModeNewRoot},
		{name: "a timeout derived from the request's context", overrides: `{"propagation": {"http-app": "derived-timeout"}}`,
			boundary: scenario.BoundaryHTTPApp, want: scenario.ModeDerivedTimeout},
		{name: "the request's context handed to background work", overrides: `{"propagation": {"app-background": "request-ctx"}}`,
			boundary: scenario.BoundaryAppBackground, want: scenario.ModeRequestCtx},
		{name: "unknown boundary", overrides: `{"propagation": {"app-cache": "drop"}}`, wantErr: scenario.ErrInvalidKnobs},
		{name: "unknown mode", overrides: `{"propagation": {"app-store": "ignore"}}`, wantErr: scenario.ErrInvalidKnobs},
		{name: "mode that cannot happen at that boundary", overrides: `{"propagation": {"store-driver": "drop"}}`,
			wantErr: scenario.ErrInvalidKnobs},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := scenario.Knobs{}.WithOverrides(json.RawMessage(tc.overrides))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("WithOverrides(%s) error = %v, want %v", tc.overrides, err, tc.wantErr)
			}
			if err == nil && got.ModeAt(tc.boundary) != tc.want {
				t.Errorf("WithOverrides(%s).ModeAt(%s) = %q, want %q", tc.overrides, tc.boundary, got.ModeAt(tc.boundary), tc.want)
			}
		})
	}
}

func TestCatalogKnobsAreValid(t *testing.T) {
	t.Parallel()
	for _, s := range scenario.Catalog() {
		if err := s.Knobs.Validate(); err != nil {
			t.Errorf("scenario %s: Validate() = %v", s.Name, err)
		}
	}
}

func TestScoreModeKnob(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		overrides string
		want      scenario.ScoreMode
		wantErr   error
	}{
		{name: "cooperative by default", overrides: ``, want: scenario.ScoreCooperative},
		{name: "blocking", overrides: `{"scoreMode": "blocking"}`, want: scenario.ScoreBlocking},
		{name: "abandon", overrides: `{"scoreMode": "abandon"}`, want: scenario.ScoreAbandon},
		{name: "abandon, leaking the goroutine", overrides: `{"scoreMode": "abandon-leaky"}`, want: scenario.ScoreAbandonLeaky},
		{name: "unknown mode", overrides: `{"scoreMode": "ignore"}`, wantErr: scenario.ErrInvalidKnobs},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := scenario.Knobs{}.WithOverrides(json.RawMessage(tc.overrides))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("WithOverrides(%s) error = %v, want %v", tc.overrides, err, tc.wantErr)
			}
			if err == nil && got.Scoring() != tc.want {
				t.Errorf("WithOverrides(%s).Scoring() = %q, want %q", tc.overrides, got.Scoring(), tc.want)
			}
		})
	}
}

func TestPairs(t *testing.T) {
	t.Parallel()
	// Each mistake is paired with its fix, and each fix with a mistake it fixes.
	want := map[string]string{
		"client-abort":              "dropped-context",
		"dropped-context":           "client-abort",
		"non-context-api":           "client-abort",
		"deadline-not-propagated":   "deadline-propagated",
		"deadline-propagated":       "deadline-not-propagated",
		"severed-chain":             "severed-chain-fixed",
		"severed-chain-fixed":       "severed-chain",
		"request-ctx-in-background": "happy-path",
		"happy-path":                "request-ctx-in-background",
		"uncancellable-step":        "cooperative-step",
		"cooperative-step":          "uncancellable-step",
		"abandon-uncancellable":     "cooperative-step",
		"abandon-leak":              "abandon-uncancellable",
	}
	names := map[string]bool{}
	for _, s := range scenario.Catalog() {
		names[s.Name] = true
	}
	for _, s := range scenario.Catalog() {
		if s.PairedWith != want[s.Name] {
			t.Errorf("%s.PairedWith = %q, want %q", s.Name, s.PairedWith, want[s.Name])
		}
		if s.PairedWith != "" && !names[s.PairedWith] {
			t.Errorf("%s is paired with %q, which is not in the catalog", s.Name, s.PairedWith)
		}
		// Comparing two runs means comparing their code: both sides of a pair show an excerpt.
		if s.PairedWith != "" && (s.Code.File == "" || s.Code.Lines == "") {
			t.Errorf("%s is paired but has no code excerpt", s.Name)
		}
	}
}

// TestCodeExcerptsMatchTheSource keeps the excerpts honest: every line of an excerpt must appear, in order,
// in the file it names. Lines may be left out between them; an excerpt marks that with a "// ..." line.
func TestCodeExcerptsMatchTheSource(t *testing.T) {
	t.Parallel()
	for _, s := range scenario.Catalog() {
		if s.Code.File == "" {
			continue
		}
		src, err := os.ReadFile(filepath.Join("..", "..", s.Code.File))
		if err != nil {
			t.Errorf("%s: reading its excerpt's file: %v", s.Name, err)
			continue
		}
		var lines []string
		for l := range strings.Lines(string(src)) {
			lines = append(lines, strings.TrimSpace(l))
		}
		from := 0
		for l := range strings.Lines(s.Code.Lines) {
			l = strings.TrimSpace(l)
			if l == "" || l == "// ..." {
				continue
			}
			i := slices.Index(lines[from:], l)
			if i < 0 {
				t.Errorf("%s: excerpt line %q is not in %s (after line %d)", s.Name, l, s.Code.File, from)
				break
			}
			from += i + 1
		}
	}
}
