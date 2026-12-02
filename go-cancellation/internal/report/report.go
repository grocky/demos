// Package report is the app layer of the demo: it generates a customer report from several database calls,
// and is where most of the interesting context handling (fan-out, timeouts, detached work) lives.
package report

import (
	"context"
	"errors"
	"fmt"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/grocky/demos/go-cancellation/internal/scenario"
	"github.com/grocky/demos/go-cancellation/internal/timeline"
)

// ErrQueryTimeout is the cause recorded when a single step of a report runs out of its own time.
var ErrQueryTimeout = errors.New("query timeout")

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
	store Store
	hub   *timeline.Hub
}

// NewService returns a Service that reads from store and records what it does in hub.
func NewService(store Store, hub *timeline.Hub) *Service {
	return &Service{store: store, hub: hub}
}

// Generate builds the report for req.CustomerID: it loads the customer, gathers their orders, payments and
// recommendations in parallel, then saves the report under req.RunID. It stops as soon as ctx is cancelled and returns an error wrapping
// ctx.Err().
func (s *Service) Generate(ctx context.Context, req Request) (Report, error) {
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

	stepCtx := ctx
	if timeout := knobs.QueryTimeout.Std(); timeout > 0 {
		var cancel context.CancelFunc
		stepCtx, cancel = context.WithTimeoutCause(ctx, timeout,
			fmt.Errorf("%w: %s took longer than %s", ErrQueryTimeout, step, timeout))
		defer cancel()
	}

	v, err := call(stepCtx, Query{Delay: knobs.Delays[step].Std(), Fail: knobs.FailStep == step})
	s.hub.EmitOutcome(stepCtx, timeline.LayerApp, string(step), err)
	// If the parent ran out first, the child reports the parent's cause, so this only matches the step's
	// own deadline.
	if cause := context.Cause(stepCtx); err != nil && errors.Is(cause, ErrQueryTimeout) {
		err = fmt.Errorf("%w: %w", cause, err)
	}
	return v, err
}
