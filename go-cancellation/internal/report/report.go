// Package report is the app layer of the demo: it generates a customer report from several database calls,
// and is where most of the interesting context handling (fan-out, timeouts, detached work) lives.
package report

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/grocky/demos/go-cancellation/internal/scenario"
	"github.com/grocky/demos/go-cancellation/internal/timeline"
)

// ErrQueryTimeout is the cause recorded when a single step of a report runs out of its own time.
var ErrQueryTimeout = errors.New("query timeout")

// errAuditTimeout is the cause recorded when the audit write runs out of its own time.
var errAuditTimeout = errors.New("audit timeout")

// defaultAuditTimeout bounds the audit write when the knobs do not. Being detached from the run's
// cancellation, the audit has nothing else to stop it from hanging.
const defaultAuditTimeout = 5 * time.Second

// notifyTimeout bounds the background notification, which nothing else can stop once the request is over.
const notifyTimeout = 5 * time.Second

// Customer is the subject of a report.
type Customer struct {
	ID   int64  `json:"id"`
	Name string `json:"name"`
}

// Order is one of a customer's orders.
type Order struct {
	ID         int64 `json:"id"`
	TotalCents int64 `json:"totalCents"`
}

// Payment is one of a customer's payments.
type Payment struct {
	ID          int64  `json:"id"`
	AmountCents int64  `json:"amountCents"`
	Method      string `json:"method"`
}

// Product is something the customer might buy next.
type Product struct {
	ID   int64  `json:"id"`
	Name string `json:"name"`
}

// Report is what a run produces.
type Report struct {
	Customer        Customer  `json:"customer"`
	Orders          []Order   `json:"orders"`
	Payments        []Payment `json:"payments"`
	Recommendations []Product `json:"recommendations"`
	// Score is the customer's loyalty score, from the scoring library.
	Score int `json:"score"`
	// Skipped lists optional steps left out because they timed out.
	Skipped []scenario.Step `json:"skipped,omitempty"`
}

// Query carries the fault injection for a single store call. It is an explicit argument, not a context
// value, because it is a parameter of the call rather than request-scoped data.
type Query struct {
	// Delay is how long the query sleeps on the database server before returning.
	Delay time.Duration
	// Fail makes the query raise an error on the database server once the delay is over.
	Fail bool
	// WithoutContext makes the store call database/sql's non-context methods (Query instead of
	// QueryContext): the mistake the non-context-api scenario shows.
	WithoutContext bool
}

// AuditEntry records how one run ended.
type AuditEntry struct {
	RunID      string
	CustomerID int64
	Outcome    AuditOutcome
	// Detail is the error, or for a cancelled run its cause.
	Detail string
}

// AuditOutcome is how a run ended, as the server saw it.
type AuditOutcome string

const (
	AuditOK        AuditOutcome = "ok"
	AuditFailed    AuditOutcome = "failed"
	AuditCancelled AuditOutcome = "cancelled"
)

// Store is what the app layer needs from the database.
type Store interface {
	LoadCustomer(ctx context.Context, id int64, q Query) (Customer, error)
	Orders(ctx context.Context, customerID int64, q Query) ([]Order, error)
	Payments(ctx context.Context, customerID int64, q Query) ([]Payment, error)
	Recommendations(ctx context.Context, customerID int64, q Query) ([]Product, error)
	// SaveReport stores r as the report of run runID, all or nothing.
	SaveReport(ctx context.Context, runID string, r Report, q Query) error
	// Notify tells the customer their report is ready.
	Notify(ctx context.Context, runID string, customerID int64, q Query) error
	// WriteAudit records how a run ended.
	WriteAudit(ctx context.Context, e AuditEntry, q Query) error
}

// Request asks for one report.
type Request struct {
	// RunID identifies the run the report is saved under.
	RunID      string
	CustomerID int64
	Knobs      scenario.Knobs
}

// Service generates reports.
type Service struct {
	store  Store
	scorer Scorer
	hub    *timeline.Hub

	busyScorers       atomic.Int64 // see ScoringStats
	scoringGoroutines atomic.Int64

	background sync.WaitGroup // work started for a run that outlives its request
}

// NewService returns a Service that reads from store, scores customers with scorer, and records what it
// does in hub.
func NewService(store Store, scorer Scorer, hub *timeline.Hub) *Service {
	return &Service{store: store, scorer: scorer, hub: hub}
}

// Generate builds the report for req.CustomerID: it loads the customer, gathers their orders, payments and
// recommendations in parallel, then saves the report under req.RunID. It stops as soon as ctx is cancelled
// and returns an error wrapping ctx.Err(). However the run ends, it is audited.
func (s *Service) Generate(ctx context.Context, req Request) (Report, error) {
	defer s.cleanupOnCancel(ctx)()
	rep, err := s.generate(ctx, req)
	s.audit(ctx, req, err)
	if err == nil {
		s.notifyInBackground(ctx, req)
	}
	return rep, err
}

// Wait waits for the background work the service has started, such as notifications. Whoever owns the
// service calls it before shutting down, so that work is finished rather than cut off.
func (s *Service) Wait() { s.background.Wait() }

// notifyInBackground tells the customer their report is ready, without making the caller wait for it. The
// work must outlive the request, so it runs under WithoutCancel: it keeps ctx's values but not its
// cancellation. In exchange it gets its own timeout, and the Service owns the goroutine: Wait waits for it.
func (s *Service) notifyInBackground(ctx context.Context, req Request) {
	var bgCtx context.Context
	var cancel context.CancelFunc
	if req.Knobs.ModeAt(scenario.BoundaryAppBackground) == scenario.ModeRequestCtx {
		bgCtx, cancel = backgroundOnRequestContext(ctx)
	} else {
		bgCtx, cancel = context.WithTimeout(context.WithoutCancel(ctx), notifyTimeout)
	}
	// Either way the work is meant to outlive the caller; only its cancellation differs.
	bgCtx = timeline.WithDetached(bgCtx)

	// Recorded before returning, so the caller's own events always show that background work is under
	// way, and a client knows to wait for the finished event below.
	s.hub.Emit(bgCtx, timeline.Event{Layer: timeline.LayerApp, Step: string(scenario.StepNotify), Kind: timeline.KindStart})
	s.background.Add(1)
	go func() {
		defer s.background.Done()
		defer cancel()
		_, _ = runStarted(bgCtx, s, scenario.StepNotify, req.Knobs, func(ctx context.Context, q Query) (struct{}, error) {
			return struct{}{}, s.store.Notify(ctx, req.RunID, req.CustomerID, q)
		})
		s.hub.Emit(bgCtx, timeline.Event{Layer: timeline.LayerApp, Kind: timeline.KindFinished, Message: "background work finished"})
	}()
}

// cleanupOnCancel registers cleanup that runs the moment ctx is cancelled, in its own goroutine, without
// waiting for the steps in flight to notice. The returned function deregisters it; if it has already
// started, it waits for it to finish, so the cleanup never outlives the run.
func (s *Service) cleanupOnCancel(ctx context.Context) (stop func()) {
	done := make(chan struct{})
	stopCleanup := context.AfterFunc(ctx, func() {
		defer close(done)
		e := timeline.Event{Layer: timeline.LayerApp, Step: string(scenario.StepCleanup), Kind: timeline.KindInfo,
			Err: ctx.Err().Error(), Message: "context.AfterFunc: ran on cancel, without waiting for the steps in flight"}
		if cause := context.Cause(ctx); cause != ctx.Err() {
			e.Cause = cause.Error()
		}
		// Cleanup runs because the caller has gone: it is meant to outlive the caller.
		s.hub.Emit(timeline.WithDetached(ctx), e)
	})
	return func() {
		if !stopCleanup() {
			<-done
		}
	}
}

// audit records how the run ended. The entry must be written however the run ended, cancelled included,
// so it runs under WithoutCancel: it keeps ctx's values (the run ID) but not its cancellation. In exchange it
// gets its own timeout, so it cannot hang. A failed audit is on the timeline but does not change the run's
// result.
func (s *Service) audit(ctx context.Context, req Request, runErr error) {
	entry := AuditEntry{RunID: req.RunID, CustomerID: req.CustomerID, Outcome: AuditOK}
	switch {
	case runErr == nil:
	case ctx.Err() != nil:
		entry.Outcome, entry.Detail = AuditCancelled, context.Cause(ctx).Error()
	default:
		entry.Outcome, entry.Detail = AuditFailed, runErr.Error()
	}

	timeout := req.Knobs.AuditTimeout.Std()
	if timeout == 0 {
		timeout = defaultAuditTimeout
	}
	auditCtx, cancel := context.WithTimeoutCause(timeline.WithDetached(context.WithoutCancel(ctx)), timeout,
		fmt.Errorf("%w: gave up after %s", errAuditTimeout, timeout))
	defer cancel()
	_, _ = runStep(auditCtx, s, scenario.StepAudit, req.Knobs, func(ctx context.Context, q Query) (struct{}, error) {
		return struct{}{}, s.store.WriteAudit(ctx, entry, q)
	})
}

func (s *Service) generate(ctx context.Context, req Request) (Report, error) {
	id := req.CustomerID
	c, err := runStep(ctx, s, scenario.StepLoadCustomer, req.Knobs, func(ctx context.Context, q Query) (Customer, error) {
		return s.store.LoadCustomer(ctx, id, q)
	})
	if err != nil {
		return Report{}, fmt.Errorf("loading customer %d: %w", id, err)
	}
	rep := Report{Customer: c}

	// The group's context is a child of ctx: cancelling ctx cancels every query in the group. It is also
	// cancelled, with the error as its cause, as soon as any query fails: without all three parts there is no
	// report, so the others stop instead of finishing work nobody will use.
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() (err error) {
		rep.Orders, err = runStep(gctx, s, scenario.StepOrders, req.Knobs, func(ctx context.Context, q Query) ([]Order, error) {
			return s.store.Orders(ctx, id, q)
		})
		return err
	})
	g.Go(func() (err error) {
		rep.Payments, err = runStep(gctx, s, scenario.StepPayments, req.Knobs, func(ctx context.Context, q Query) ([]Payment, error) {
			return s.store.Payments(ctx, id, q)
		})
		return err
	})
	g.Go(func() (err error) {
		step := scenario.StepRecommendations
		rep.Recommendations, err = runStep(gctx, s, step, req.Knobs, func(ctx context.Context, q Query) ([]Product, error) {
			return s.store.Recommendations(ctx, id, q)
		})
		// Recommendations are nice to have. If only this query ran out of time (the run itself is still
		// live), leave them out rather than failing the report and cancelling the other queries.
		if errors.Is(err, ErrQueryTimeout) && gctx.Err() == nil {
			s.hub.Emit(gctx, timeline.Event{Layer: timeline.LayerApp, Step: string(step), Kind: timeline.KindInfo,
				Message: "optional: continuing without it"})
			rep.Skipped = append(rep.Skipped, step)
			return nil
		}
		return err
	})
	if err := g.Wait(); err != nil {
		return Report{}, fmt.Errorf("gathering data for customer %d: %w", id, err)
	}

	if rep.Score, err = s.score(ctx, req, rep); err != nil {
		return Report{}, fmt.Errorf("scoring customer %d: %w", id, err)
	}

	_, err = runStep(ctx, s, scenario.StepSaveReport, req.Knobs, func(ctx context.Context, q Query) (struct{}, error) {
		return struct{}{}, s.store.SaveReport(ctx, req.RunID, rep, q)
	})
	if err != nil {
		return Report{}, fmt.Errorf("saving report for customer %d: %w", id, err)
	}
	return rep, nil
}

// runStep runs one step of a report, recording when it starts and how it ends. With a query timeout, the
// step gets its own deadline: a child of ctx, so it can end this step early but never the caller's work.
// An error caused by that deadline wraps ErrQueryTimeout, so callers can tell it from the run being
// cancelled.
func runStep[T any](ctx context.Context, s *Service, step scenario.Step, knobs scenario.Knobs, call func(context.Context, Query) (T, error)) (T, error) {
	s.hub.Emit(ctx, timeline.Event{Layer: timeline.LayerApp, Step: string(step), Kind: timeline.KindStart})
	return runStarted(ctx, s, step, knobs, call)
}

// runStarted is runStep for a step whose start has already been recorded.
func runStarted[T any](ctx context.Context, s *Service, step scenario.Step, knobs scenario.Knobs, call func(context.Context, Query) (T, error)) (T, error) {
	stepCtx := ctx
	if timeout := knobs.QueryTimeout.Std(); timeout > 0 {
		var cancel context.CancelFunc
		stepCtx, cancel = context.WithTimeoutCause(ctx, timeout,
			fmt.Errorf("%w: %s took longer than %s", ErrQueryTimeout, step, timeout))
		defer cancel()
	}

	callCtx := stepCtx
	if knobs.ModeAt(scenario.BoundaryAppStore) == scenario.ModeDrop {
		callCtx = dropContext(stepCtx)
	}
	v, err := call(callCtx, Query{
		Delay:          knobs.Delays[step].Std(),
		Fail:           knobs.FailStep == step,
		WithoutContext: knobs.ModeAt(scenario.BoundaryStoreDriver) == scenario.ModeNoCtxAPI,
	})
	s.hub.EmitOutcome(stepCtx, timeline.LayerApp, string(step), err)
	// If the parent ran out first, the child reports the parent's cause, so this only matches the step's
	// own deadline.
	if cause := context.Cause(stepCtx); err != nil && errors.Is(cause, ErrQueryTimeout) {
		err = fmt.Errorf("%w: %w", cause, err)
	}
	return v, err
}
