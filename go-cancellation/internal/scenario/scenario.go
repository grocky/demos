// Package scenario defines the knobs that shape a demo run and the catalog of named presets. The UI and the
// CLI both start runs from this catalog, optionally overriding individual knobs.
package scenario

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"
)

// ErrInvalidKnobs is returned when knob overrides cannot be applied.
var ErrInvalidKnobs = errors.New("invalid knobs")

// Step names a unit of work in the report the app generates.
type Step string

const (
	StepLoadCustomer    Step = "load-customer"
	StepOrders          Step = "orders"
	StepPayments        Step = "payments"
	StepRecommendations Step = "recommendations"
	// StepScore is not a query: it is CPU-bound work in a library, between gathering the data and saving
	// the report. Its delay is how long the scoring keeps the CPU busy.
	StepScore      Step = "score"
	StepSaveReport Step = "save-report"
	// StepAudit records how the run ended. It runs detached from the run's cancellation, so it happens
	// however the run ends.
	StepAudit Step = "audit"
	// StepNotify tells the customer their report is ready. The app starts it in the background once the
	// report is saved, and does not wait for it before answering.
	StepNotify Step = "notify"
	// StepCleanup is not a query: it is the cleanup the app registers with context.AfterFunc, which runs
	// only if the run is cancelled.
	StepCleanup Step = "cleanup"
)

// Boundary is a place where the context is handed from one layer to the next.
type Boundary string

const (
	BoundaryHTTPApp       Boundary = "http-app"       // the handler calling the report service
	BoundaryAppStore      Boundary = "app-store"      // the service calling a store method
	BoundaryStoreDriver   Boundary = "store-driver"   // the store calling database/sql
	BoundaryAppBackground Boundary = "app-background" // the service starting work that outlives the request
)

// Mode is how the context crosses a boundary: correctly, or by one of the mistakes the demo shows.
type Mode string

const (
	ModePropagate Mode = "propagate"  // passes ctx on: correct, and the default
	ModeDrop      Mode = "drop"       // passes context.Background() instead
	ModeNoCtxAPI  Mode = "no-ctx-api" // calls db.Query instead of db.QueryContext
	// ModeNewRoot wraps the call in a timeout on a fresh root, context.WithTimeout(context.Background(), ...):
	// the timeout works, but the caller's cancellation and deadline no longer reach the work.
	ModeNewRoot Mode = "new-root"
	// ModeDerivedTimeout is the fix for ModeNewRoot: the same timeout, derived from ctx, so it can only
	// shorten the caller's.
	ModeDerivedTimeout Mode = "derived-timeout"
	// ModeRequestCtx hands work that must outlive the request the request's own context, which ends when
	// the handler returns.
	ModeRequestCtx Mode = "request-ctx"
)

// modesAt lists the mistakes each boundary can show, besides propagating correctly.
var modesAt = map[Boundary][]Mode{
	BoundaryHTTPApp:       {ModeNewRoot, ModeDerivedTimeout},
	BoundaryAppStore:      {ModeDrop},
	BoundaryStoreDriver:   {ModeNoCtxAPI},
	BoundaryAppBackground: {ModeRequestCtx},
}

// Duration is a time.Duration that reads and writes as a Go duration string ("1.5s") in JSON, so knobs are
// readable in the UI, the CLI and the API.
type Duration time.Duration

// Std returns d as a time.Duration.
func (d Duration) Std() time.Duration { return time.Duration(d) }

func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("duration must be a string such as \"1.5s\": %w", err)
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	*d = Duration(v)
	return nil
}

// Knobs shape a single run. The zero value is a run with no delays and no timeouts.
type Knobs struct {
	// RequestTimeout bounds the whole run on the server. Zero means no server-side timeout.
	RequestTimeout Duration `json:"requestTimeout,omitempty"`
	// QueryTimeout bounds each step of the report on its own. Zero means no per-step timeout.
	QueryTimeout Duration `json:"queryTimeout,omitempty"`
	// AuditTimeout bounds the audit write, which is detached from the run's own cancellation. Zero means the
	// service's default.
	AuditTimeout Duration `json:"auditTimeout,omitempty"`
	// Delays is how long each step's database query sleeps on the Postgres server.
	Delays map[Step]Duration `json:"delays,omitempty"`
	// Propagation sets how the context crosses each boundary. Boundaries not listed propagate it.
	Propagation map[Boundary]Mode `json:"propagation,omitempty"`
	// ScoreMode picks how the app calls the scoring library, which has no context. Empty means cooperative.
	ScoreMode ScoreMode `json:"scoreMode,omitempty"`
	// FailStep names a step whose query raises an error on the database server after its delay.
	FailStep Step `json:"failStep,omitempty"`
	// ClientCancelAfter is when the client (UI or CLI) cancels the run by hanging up. Zero means it never
	// does. The client acts on it; the server ignores it, because a server cannot cancel on a client's behalf.
	ClientCancelAfter Duration `json:"clientCancelAfter,omitempty"`
	// ClientTimeout is how long the client waits for the run before it gives up and hangs up. Zero means it
	// waits as long as it takes. Like ClientCancelAfter, only the client acts on it.
	ClientTimeout Duration `json:"clientTimeout,omitempty"`
	// PropagateDeadline makes the client send its deadline to the server, which then enforces it itself.
	// Without it the server only finds out that the client hung up.
	PropagateDeadline bool `json:"propagateDeadline,omitempty"`
	// ShutdownServerAfter is when the client asks the server to shut down, through the admin endpoint (the
	// server must run with --allow-shutdown). Zero means it never does. Only the client acts on it.
	ShutdownServerAfter Duration `json:"shutdownServerAfter,omitempty"`
}

// WithOverrides returns a copy of k with the knobs present in raw (a JSON object) replaced. Empty or null raw
// returns an unchanged copy. Unknown knob names are rejected so that typos fail loudly during a demo.
func (k Knobs) WithOverrides(raw json.RawMessage) (Knobs, error) {
	out := k
	out.Delays = maps.Clone(k.Delays)
	out.Propagation = maps.Clone(k.Propagation)
	if len(bytes.TrimSpace(raw)) == 0 {
		return out, out.Validate()
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&out); err != nil {
		return Knobs{}, fmt.Errorf("%w: %v", ErrInvalidKnobs, err)
	}
	if err := out.Validate(); err != nil {
		return Knobs{}, err
	}
	return out, nil
}

// Validate reports knobs that name an unknown boundary, or a mode that boundary cannot show.
func (k Knobs) Validate() error {
	for b, m := range k.Propagation {
		modes, ok := modesAt[b]
		if !ok {
			return fmt.Errorf("%w: unknown boundary %q", ErrInvalidKnobs, b)
		}
		if m != ModePropagate && !slices.Contains(modes, m) {
			return fmt.Errorf("%w: mode %q is not available at boundary %q", ErrInvalidKnobs, m, b)
		}
	}
	if !slices.Contains(scoreModes, k.Scoring()) {
		return fmt.Errorf("%w: unknown score mode %q", ErrInvalidKnobs, k.ScoreMode)
	}
	return nil
}

// ScoreMode is how the app calls the scoring step, whose library takes no context.
type ScoreMode string

const (
	// ScoreCooperative calls ScoreContext, the version that checks ctx: the fix, when you own the code.
	ScoreCooperative ScoreMode = "cooperative"
	// ScoreBlocking calls Score and waits: the caller cannot leave until scoring is over.
	ScoreBlocking ScoreMode = "blocking"
	// ScoreAbandon calls Score in a goroutine and stops waiting when ctx is done. The caller is free, but the
	// work runs on; a buffered result channel lets the goroutine exit when it ends.
	ScoreAbandon ScoreMode = "abandon"
	// ScoreAbandonLeaky is ScoreAbandon with an unbuffered channel: once the caller has left, nobody receives
	// the result, and the goroutine blocks on its send forever.
	ScoreAbandonLeaky ScoreMode = "abandon-leaky"
)

var scoreModes = []ScoreMode{ScoreCooperative, ScoreBlocking, ScoreAbandon, ScoreAbandonLeaky}

// Scoring returns how the app calls the scoring step.
func (k Knobs) Scoring() ScoreMode {
	if k.ScoreMode == "" {
		return ScoreCooperative
	}
	return k.ScoreMode
}

// ModeAt returns how the context crosses boundary b.
func (k Knobs) ModeAt(b Boundary) Mode {
	if m, ok := k.Propagation[b]; ok {
		return m
	}
	return ModePropagate
}

// Outcome is how a run ends, as its client sees it.
type Outcome string

const (
	OutcomeReport          Outcome = "report"           // the client got a report
	OutcomeFailed          Outcome = "failed"           // the server reported an error
	OutcomeClientCancelled Outcome = "client-cancelled" // the client hung up first
)

// Expectation is what a scenario must show when it runs. The acceptance suite checks every scenario against
// its expectation, and the UI shows it to the presenter. Every scenario must also leave no orphaned work and
// nothing running on Postgres once it finishes, unless the scenario exists to show otherwise.
type Expectation struct {
	Outcome Outcome `json:"outcome"`
	// Done, Cancelled and Failed list the steps the app layer completes, cancels and sees fail.
	Done      []Step `json:"done,omitempty"`
	Cancelled []Step `json:"cancelled,omitempty"`
	Failed    []Step `json:"failed,omitempty"`
	// Cause is text every cancelled step's cause, and a failed run's error or cause, must contain.
	Cause string `json:"cause,omitempty"`
	// Skipped lists optional steps the report leaves out.
	Skipped []Step `json:"skipped,omitempty"`
	// Saved says whether the report is in the database once the run is over. A run that does not save it
	// must leave none of it behind.
	Saved bool `json:"saved,omitempty"`
	// CleanedUp says whether the cleanup registered with context.AfterFunc runs. It runs exactly once when
	// the run is cancelled, and never otherwise.
	CleanedUp bool `json:"cleanedUp,omitempty"`
	// LeaksGoroutine says whether the run leaves a goroutine behind that never exits.
	LeaksGoroutine bool `json:"leaksGoroutine,omitempty"`
	// Notified says whether the customer is told their report is ready, by work the app starts in the
	// background once it has saved the report.
	Notified bool `json:"notified,omitempty"`
	// Orphaned says the run leaves orphaned work: work that carried on after its caller had gone. Only the
	// scenarios that show a mistake expect it.
	Orphaned bool `json:"orphaned,omitempty"`
	// OutliveClient lists the steps whose queries are still running on Postgres shortly after the client
	// hung up. The audit, which outlives the client on purpose, is not counted.
	OutliveClient []Step `json:"outliveClient,omitempty"`
}

// Scenario is a named preset of knobs that demonstrates one kind of cancellation.
type Scenario struct {
	Name        string      `json:"name"`
	Description string      `json:"description"`
	Knobs       Knobs       `json:"knobs"`
	Expect      Expectation `json:"expect"`
	// PairedWith names the scenario to compare this one with: a mistake's fix, or a mistake a fix fixes.
	PairedWith string `json:"pairedWith,omitempty"`
	// Code is the few lines of the demo's own code that make the difference.
	Code CodeExcerpt `json:"code,omitzero"`
}

// CodeExcerpt quotes the demo's own code. A test checks that every line still appears, in order, in File.
type CodeExcerpt struct {
	File  string `json:"file"`  // relative to the module root
	Lines string `json:"lines"` // "// ..." marks lines left out
}

var (
	allSteps      = []Step{StepLoadCustomer, StepOrders, StepPayments, StepRecommendations, StepScore, StepSaveReport, StepNotify}
	fanOutSteps   = []Step{StepOrders, StepPayments, StepRecommendations}
	fanOutAndLoad = []Step{StepLoadCustomer, StepOrders, StepPayments, StepRecommendations}
	// beforeSaving is every step up to saving the report: reading, then scoring.
	beforeSaving = []Step{StepLoadCustomer, StepOrders, StepPayments, StepRecommendations, StepScore}
)

// Catalog returns every scenario, in the order a presenter would run them. Each call returns fresh values, so
// callers may modify what they get back.
func Catalog() []Scenario {
	return []Scenario{
		{
			Name:        "happy-path",
			PairedWith:  "request-ctx-in-background",
			Code:        CodeExcerpt{File: "internal/report/report.go", Lines: `bgCtx, cancel = context.WithTimeout(context.WithoutCancel(ctx), notifyTimeout)`},
			Description: "Baseline: every step finishes quickly and nothing is cancelled.",
			Knobs: Knobs{
				Delays: map[Step]Duration{
					StepLoadCustomer:    Duration(200 * time.Millisecond),
					StepOrders:          Duration(300 * time.Millisecond),
					StepPayments:        Duration(250 * time.Millisecond),
					StepRecommendations: Duration(400 * time.Millisecond),
				},
			},
			Expect: Expectation{Outcome: OutcomeReport, Done: allSteps, Saved: true, Notified: true},
		},
		{
			Name:       "client-abort",
			PairedWith: "dropped-context",
			Code:       CodeExcerpt{File: "internal/store/store.go", Lines: `rows, err := db.QueryContext(ctx, tagged(step, query), args...)`},
			Description: "The client gives up during the three parallel queries. Hanging up cancels the request " +
				"context, the cancellation reaches all three queries, and Postgres stops them.",
			Knobs: Knobs{
				Delays: map[Step]Duration{
					StepLoadCustomer:    Duration(200 * time.Millisecond),
					StepOrders:          Duration(10 * time.Second),
					StepPayments:        Duration(10 * time.Second),
					StepRecommendations: Duration(10 * time.Second),
				},
				ClientCancelAfter: Duration(1500 * time.Millisecond),
			},
			Expect: Expectation{
				Outcome:   OutcomeClientCancelled,
				Done:      []Step{StepLoadCustomer},
				Cancelled: fanOutSteps,
				CleanedUp: true,
			},
		},
		{
			Name: "request-timeout",
			Description: "The server gives the whole run 2s, but the parallel queries take 5s. The deadline fires " +
				"on the server, cancels every query, and each layer records why: the request timeout.",
			Knobs: Knobs{
				RequestTimeout: Duration(2 * time.Second),
				Delays: map[Step]Duration{
					StepLoadCustomer:    Duration(200 * time.Millisecond),
					StepOrders:          Duration(5 * time.Second),
					StepPayments:        Duration(5 * time.Second),
					StepRecommendations: Duration(5 * time.Second),
				},
			},
			Expect: Expectation{
				Outcome:   OutcomeFailed,
				Done:      []Step{StepLoadCustomer},
				Cancelled: fanOutSteps,
				Cause:     "request timeout",
				CleanedUp: true,
			},
		},
		{
			Name:       "deadline-not-propagated",
			PairedWith: "deadline-propagated",
			Code:       CodeExcerpt{File: "internal/client/client.go", Lines: `req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/api/runs", bytes.NewReader(body))`},
			Description: "The client allows itself 1s, but keeps that to itself. At 1s it gives up by hanging " +
				"up; the server stops only because it notices the closed connection, and all it learns is " +
				"that the client went away. It cannot say why, nor tell the client anything. Compare " +
				"deadline-propagated.",
			Knobs: Knobs{
				Delays: map[Step]Duration{
					StepLoadCustomer:    Duration(200 * time.Millisecond),
					StepOrders:          Duration(5 * time.Second),
					StepPayments:        Duration(5 * time.Second),
					StepRecommendations: Duration(5 * time.Second),
				},
				ClientTimeout: Duration(1 * time.Second),
			},
			Expect: Expectation{
				Outcome:   OutcomeClientCancelled,
				Done:      []Step{StepLoadCustomer},
				Cancelled: fanOutSteps,
				CleanedUp: true,
			},
		},
		{
			Name:       "deadline-propagated",
			PairedWith: "deadline-not-propagated",
			Code: CodeExcerpt{File: "internal/client/client.go", Lines: `req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/api/runs", bytes.NewReader(body))
// ...
if d, ok := ctx.Deadline(); ok && opts.PropagateDeadline {
	req.Header.Set(web.DeadlineHeader, d.Add(-DeadlineMargin).Format(time.RFC3339Nano))
}`},
			Description: "The same 1s client timeout, sent to the server in X-Request-Deadline (500ms early, so " +
				"the answer can travel back). The server's context now carries the client's deadline: it " +
				"stops the queries itself, every layer records the client deadline as the cause, and the " +
				"client gets a proper answer instead of hanging up.",
			Knobs: Knobs{
				Delays: map[Step]Duration{
					StepLoadCustomer:    Duration(200 * time.Millisecond),
					StepOrders:          Duration(5 * time.Second),
					StepPayments:        Duration(5 * time.Second),
					StepRecommendations: Duration(5 * time.Second),
				},
				ClientTimeout:     Duration(1 * time.Second),
				PropagateDeadline: true,
			},
			Expect: Expectation{
				Outcome:   OutcomeFailed,
				Done:      []Step{StepLoadCustomer},
				Cancelled: fanOutSteps,
				Cause:     "client deadline",
				CleanedUp: true,
			},
		},
		{
			Name: "graceful-shutdown",
			Description: "At 1s the client asks the server to shut down (it must run with --allow-shutdown). " +
				"Phase 1, draining: new connections are refused, and the run carries on for the server's " +
				"--drain-timeout. Shutdown alone never cancels it. Phase 2: the server cancels its base " +
				"context with ErrServerShutdown, the queries stop, and the client, still connected, is told why.",
			Knobs: Knobs{
				Delays: map[Step]Duration{
					StepLoadCustomer:    Duration(200 * time.Millisecond),
					StepOrders:          Duration(10 * time.Second),
					StepPayments:        Duration(10 * time.Second),
					StepRecommendations: Duration(10 * time.Second),
				},
				ShutdownServerAfter: Duration(1 * time.Second),
			},
			Expect: Expectation{
				Outcome:   OutcomeFailed,
				Done:      []Step{StepLoadCustomer},
				Cancelled: fanOutSteps,
				Cause:     "server shutting down",
				CleanedUp: true,
			},
		},
		{
			Name:       "dropped-context",
			PairedWith: "client-abort",
			Code: CodeExcerpt{File: "internal/report/unpropagated.go", Lines: `func dropContext(ctx context.Context) context.Context {
	return timeline.WithTagsOf(context.Background(), ctx)
}`},
			Description: "The mistake: the app hands the store context.Background() instead of ctx. The client " +
				"gives up at 1s, but nothing can reach the orders query: it runs its full 5s on Postgres, " +
				"holding a connection, and the app then saves a report nobody will read. The timeline flags " +
				"that work as orphaned. Compare client-abort.",
			Knobs: Knobs{
				Propagation: map[Boundary]Mode{BoundaryAppStore: ModeDrop},
				Delays: map[Step]Duration{
					StepLoadCustomer:    Duration(200 * time.Millisecond),
					StepOrders:          Duration(5 * time.Second),
					StepPayments:        Duration(300 * time.Millisecond),
					StepRecommendations: Duration(400 * time.Millisecond),
				},
				ClientCancelAfter: Duration(1 * time.Second),
			},
			Expect: Expectation{
				Outcome:       OutcomeClientCancelled,
				Done:          allSteps,
				Saved:         true,
				Notified:      true,
				CleanedUp:     true,
				Orphaned:      true,
				OutliveClient: []Step{StepOrders},
			},
		},
		{
			Name:       "non-context-api",
			PairedWith: "client-abort",
			Code: CodeExcerpt{File: "internal/store/unpropagated.go", Lines: `func (w withoutContext) QueryContext(_ context.Context, query string, args ...any) (*sql.Rows, error) {
	return w.db.Query(query, args...)
}`},
			Description: "The same outcome as dropped-context, from code that looks right: every call passes ctx, " +
				"but the store calls db.Query, not db.QueryContext, so the driver never sees it. A one-word " +
				"difference that compiles and passes go vet; the noctx and contextcheck linters catch it.",
			Knobs: Knobs{
				Propagation: map[Boundary]Mode{BoundaryStoreDriver: ModeNoCtxAPI},
				Delays: map[Step]Duration{
					StepLoadCustomer:    Duration(200 * time.Millisecond),
					StepOrders:          Duration(5 * time.Second),
					StepPayments:        Duration(300 * time.Millisecond),
					StepRecommendations: Duration(400 * time.Millisecond),
				},
				ClientCancelAfter: Duration(1 * time.Second),
			},
			Expect: Expectation{
				Outcome:       OutcomeClientCancelled,
				Done:          allSteps,
				Saved:         true,
				Notified:      true,
				CleanedUp:     true,
				Orphaned:      true,
				OutliveClient: []Step{StepOrders},
			},
		},
		{
			Name:       "severed-chain",
			PairedWith: "severed-chain-fixed",
			Code:       CodeExcerpt{File: "internal/web/unpropagated.go", Lines: `return context.WithTimeout(timeline.WithTagsOf(context.Background(), ctx), appCallTimeout)`},
			Description: "The mistake: someone wrapped the app call in a 5s timeout on a fresh root, " +
				"context.WithTimeout(context.Background(), 5s). The timeout works, so it looks right. But the " +
				"client hangs up at 1s and the server's own 2s request timeout fires, and neither reaches the " +
				"app: the queries run on until the 5s timeout stops them. Compare severed-chain-fixed.",
			Knobs: Knobs{
				Propagation:    map[Boundary]Mode{BoundaryHTTPApp: ModeNewRoot},
				RequestTimeout: Duration(2 * time.Second),
				Delays: map[Step]Duration{
					StepLoadCustomer:    Duration(200 * time.Millisecond),
					StepOrders:          Duration(10 * time.Second),
					StepPayments:        Duration(10 * time.Second),
					StepRecommendations: Duration(10 * time.Second),
				},
				ClientCancelAfter: Duration(1 * time.Second),
			},
			Expect: Expectation{
				Outcome:       OutcomeClientCancelled,
				Done:          []Step{StepLoadCustomer},
				Cancelled:     fanOutSteps,
				CleanedUp:     true,
				OutliveClient: fanOutSteps,
			},
		},
		{
			Name:       "severed-chain-fixed",
			PairedWith: "severed-chain",
			Code:       CodeExcerpt{File: "internal/web/web.go", Lines: `genCtx, cancel = context.WithTimeout(ctx, appCallTimeout)`},
			Description: "The fix for severed-chain: the same 5s timeout, derived from the request's context, " +
				"context.WithTimeout(ctx, 5s). A derived timeout can only shorten its parent's, so the client " +
				"hanging up at 1s still reaches every query.",
			Knobs: Knobs{
				Propagation:    map[Boundary]Mode{BoundaryHTTPApp: ModeDerivedTimeout},
				RequestTimeout: Duration(2 * time.Second),
				Delays: map[Step]Duration{
					StepLoadCustomer:    Duration(200 * time.Millisecond),
					StepOrders:          Duration(10 * time.Second),
					StepPayments:        Duration(10 * time.Second),
					StepRecommendations: Duration(10 * time.Second),
				},
				ClientCancelAfter: Duration(1 * time.Second),
			},
			Expect: Expectation{
				Outcome:   OutcomeClientCancelled,
				Done:      []Step{StepLoadCustomer},
				Cancelled: fanOutSteps,
				CleanedUp: true,
			},
		},
		{
			Name:       "request-ctx-in-background",
			PairedWith: "happy-path",
			Code:       CodeExcerpt{File: "internal/report/unpropagated.go", Lines: `return context.WithTimeout(ctx, notifyTimeout)`},
			Description: "The opposite mistake: the run succeeds, then the app starts the customer notification " +
				"in the background with the request's own context. The server cancels that context the moment " +
				"the handler returns, so the notification is cancelled before it is sent. The fix, used by " +
				"every other scenario, is context.WithoutCancel with the notification's own timeout.",
			Knobs: Knobs{
				Propagation: map[Boundary]Mode{BoundaryAppBackground: ModeRequestCtx},
				Delays: map[Step]Duration{
					StepLoadCustomer:    Duration(200 * time.Millisecond),
					StepOrders:          Duration(300 * time.Millisecond),
					StepPayments:        Duration(250 * time.Millisecond),
					StepRecommendations: Duration(400 * time.Millisecond),
					StepNotify:          Duration(1 * time.Second),
				},
			},
			Expect: Expectation{
				Outcome:   OutcomeReport,
				Done:      []Step{StepLoadCustomer, StepOrders, StepPayments, StepRecommendations, StepScore, StepSaveReport},
				Cancelled: []Step{StepNotify},
				Saved:     true,
			},
		},
		{
			Name:       "uncancellable-step",
			PairedWith: "cooperative-step",
			Code:       CodeExcerpt{File: "internal/report/unpropagated.go", Lines: `return s.scorer.Score(in)`},
			Description: "Scoring calls a library with no context, and waits for it: 3s of CPU. The client hangs " +
				"up at 1s, but the handler is stuck in Score until it returns at about 3.4s. Only then does the " +
				"next step see the cancelled context and stop at once. Cancellation is late, not lost: one call " +
				"without a context delays it for the whole chain.",
			Knobs: Knobs{
				ScoreMode: ScoreBlocking,
				Delays: map[Step]Duration{
					StepLoadCustomer:    Duration(100 * time.Millisecond),
					StepOrders:          Duration(200 * time.Millisecond),
					StepPayments:        Duration(150 * time.Millisecond),
					StepRecommendations: Duration(250 * time.Millisecond),
					StepScore:           Duration(3 * time.Second),
				},
				ClientCancelAfter: Duration(1 * time.Second),
			},
			Expect: Expectation{
				Outcome:   OutcomeClientCancelled,
				Done:      beforeSaving,
				Cancelled: []Step{StepSaveReport},
				CleanedUp: true,
				Orphaned:  true,
			},
		},
		{
			Name:       "abandon-uncancellable",
			PairedWith: "cooperative-step",
			Code: CodeExcerpt{File: "internal/report/score.go", Lines: `v, err = s.scoreAbandoning(ctx, in, make(chan int, 1))
// ...
go func() {
	// ...
	v := s.scorer.Score(in)
	// ...
	result <- v
}()
select {
case v := <-result:
	return v, nil
case <-ctx.Done():
	return 0, ctx.Err()
}`},
			Description: "The best you can do with a call you cannot cancel: run it in a goroutine and stop " +
				"waiting when the context is done. The handler returns at 1s, but scoring is not stopped: the " +
				"busy-scorers gauge stays up until it finishes, for nobody, at about 3.4s. The goroutine then " +
				"hands its result to a buffered channel and exits. Responsive, but not free.",
			Knobs: Knobs{
				ScoreMode: ScoreAbandon,
				Delays: map[Step]Duration{
					StepLoadCustomer:    Duration(100 * time.Millisecond),
					StepOrders:          Duration(200 * time.Millisecond),
					StepPayments:        Duration(150 * time.Millisecond),
					StepRecommendations: Duration(250 * time.Millisecond),
					StepScore:           Duration(3 * time.Second),
				},
				ClientCancelAfter: Duration(1 * time.Second),
			},
			Expect: Expectation{
				Outcome:   OutcomeClientCancelled,
				Done:      beforeSaving, // scoring finishes, after the caller stopped waiting
				Cancelled: []Step{StepScore},
				CleanedUp: true,
				Orphaned:  true,
			},
		},
		{
			Name:       "abandon-leak",
			PairedWith: "abandon-uncancellable",
			Code:       CodeExcerpt{File: "internal/report/unpropagated.go", Lines: `return s.scoreAbandoning(ctx, in, make(chan int))`},
			Description: "abandon-uncancellable with an unbuffered result channel. When scoring finishes, nobody " +
				"is left to receive its result, so the goroutine blocks on the send forever: the scoring " +
				"goroutines gauge never comes back down, and each run adds one more.",
			Knobs: Knobs{
				ScoreMode: ScoreAbandonLeaky,
				Delays: map[Step]Duration{
					StepLoadCustomer:    Duration(100 * time.Millisecond),
					StepOrders:          Duration(200 * time.Millisecond),
					StepPayments:        Duration(150 * time.Millisecond),
					StepRecommendations: Duration(250 * time.Millisecond),
					StepScore:           Duration(3 * time.Second),
				},
				ClientCancelAfter: Duration(1 * time.Second),
			},
			Expect: Expectation{
				Outcome:        OutcomeClientCancelled,
				Done:           beforeSaving,
				Cancelled:      []Step{StepScore},
				CleanedUp:      true,
				Orphaned:       true,
				LeaksGoroutine: true,
			},
		},
		{
			Name:       "cooperative-step",
			PairedWith: "uncancellable-step",
			Code:       CodeExcerpt{File: "internal/report/score.go", Lines: `v, err = s.scorer.ScoreContext(ctx, in)`},
			Description: "The fix, when you own the code: the same scoring written to check its context between " +
				"10ms chunks of work. It stops within a chunk of the client hanging up at 1s, and nothing " +
				"outlives the request.",
			Knobs: Knobs{
				ScoreMode: ScoreCooperative,
				Delays: map[Step]Duration{
					StepLoadCustomer:    Duration(100 * time.Millisecond),
					StepOrders:          Duration(200 * time.Millisecond),
					StepPayments:        Duration(150 * time.Millisecond),
					StepRecommendations: Duration(250 * time.Millisecond),
					StepScore:           Duration(3 * time.Second),
				},
				ClientCancelAfter: Duration(1 * time.Second),
			},
			Expect: Expectation{
				Outcome:   OutcomeClientCancelled,
				Done:      fanOutAndLoad,
				Cancelled: []Step{StepScore},
				CleanedUp: true,
			},
		},
		{
			Name: "fan-out-fail-fast",
			Description: "Payments fails after 1s while orders and recommendations would take 10s. Without " +
				"payments there is no report, so the errgroup cancels the other two at once, with the " +
				"payments error as the cause.",
			Knobs: Knobs{
				FailStep: StepPayments,
				Delays: map[Step]Duration{
					StepLoadCustomer:    Duration(200 * time.Millisecond),
					StepOrders:          Duration(10 * time.Second),
					StepPayments:        Duration(1 * time.Second),
					StepRecommendations: Duration(10 * time.Second),
				},
			},
			Expect: Expectation{
				Outcome:   OutcomeFailed,
				Done:      []Step{StepLoadCustomer},
				Failed:    []Step{StepPayments},
				Cancelled: []Step{StepOrders, StepRecommendations},
				Cause:     "injected failure in payments",
			},
		},
		{
			Name: "query-timeout-fallback",
			Description: "Each query gets 500ms of its own. Recommendations take 3s, so only that query is " +
				"cancelled: its deadline is a child of the request's, not the other way round. Recommendations " +
				"are optional, so the report comes back without them.",
			Knobs: Knobs{
				QueryTimeout: Duration(500 * time.Millisecond),
				Delays: map[Step]Duration{
					StepLoadCustomer:    Duration(100 * time.Millisecond),
					StepOrders:          Duration(200 * time.Millisecond),
					StepPayments:        Duration(150 * time.Millisecond),
					StepRecommendations: Duration(3 * time.Second),
				},
			},
			Expect: Expectation{
				Outcome:   OutcomeReport,
				Done:      []Step{StepLoadCustomer, StepOrders, StepPayments, StepScore, StepSaveReport, StepNotify},
				Cancelled: []Step{StepRecommendations},
				Cause:     "query timeout",
				Skipped:   []Step{StepRecommendations},
				Saved:     true,
				Notified:  true,
			},
		},
		{
			Name: "rollback-on-cancel",
			Description: "The client gives up while the report is being saved: the header row is written, the " +
				"lines are not. The transaction was begun with the request context, so cancelling it rolls the " +
				"transaction back and not one row of the report is kept.",
			Knobs: Knobs{
				Delays: map[Step]Duration{
					StepLoadCustomer:    Duration(200 * time.Millisecond),
					StepOrders:          Duration(300 * time.Millisecond),
					StepPayments:        Duration(250 * time.Millisecond),
					StepRecommendations: Duration(400 * time.Millisecond),
					StepSaveReport:      Duration(5 * time.Second),
				},
				ClientCancelAfter: Duration(1500 * time.Millisecond),
			},
			Expect: Expectation{
				Outcome:   OutcomeClientCancelled,
				Done:      beforeSaving,
				Cancelled: []Step{StepSaveReport},
				CleanedUp: true,
			},
		},
		{
			Name: "detached-audit",
			Description: "The client gives up during the parallel queries, yet the run is still audited. The " +
				"audit runs under WithoutCancel, so it keeps the run's values but not its cancellation, and " +
				"its own timeout stops it from hanging. It finishes a second after the client left; the " +
				"server waits for it before the run is finished.",
			Knobs: Knobs{
				Delays: map[Step]Duration{
					StepLoadCustomer:    Duration(200 * time.Millisecond),
					StepOrders:          Duration(10 * time.Second),
					StepPayments:        Duration(10 * time.Second),
					StepRecommendations: Duration(10 * time.Second),
					StepAudit:           Duration(1 * time.Second),
				},
				AuditTimeout:      Duration(3 * time.Second),
				ClientCancelAfter: Duration(1500 * time.Millisecond),
			},
			Expect: Expectation{
				Outcome:   OutcomeClientCancelled,
				Done:      []Step{StepLoadCustomer},
				Cancelled: fanOutSteps,
				CleanedUp: true,
			},
		},
	}
}

// Find returns the scenario with the given name.
func Find(name string) (Scenario, bool) {
	for _, s := range Catalog() {
		if s.Name == name {
			return s, true
		}
	}
	return Scenario{}, false
}
