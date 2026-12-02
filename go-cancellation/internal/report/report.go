// Package report is the app layer of the demo: it generates a customer report from several database calls,
// and is where most of the interesting context handling (fan-out, timeouts, detached work) lives.
package report

import (
	"context"
	"fmt"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/grocky/demos/go-cancellation/internal/scenario"
	"github.com/grocky/demos/go-cancellation/internal/timeline"
)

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
}

// Query carries the fault injection for a single store call. It is an explicit argument, not a context
// value, because it is a parameter of the call rather than request-scoped data.
type Query struct {
	// Delay is how long the query sleeps on the database server before returning.
	Delay time.Duration
}

// Store is what the app layer needs from the database.
type Store interface {
	LoadCustomer(ctx context.Context, id int64, q Query) (Customer, error)
	Orders(ctx context.Context, customerID int64, q Query) ([]Order, error)
	Payments(ctx context.Context, customerID int64, q Query) ([]Payment, error)
	Recommendations(ctx context.Context, customerID int64, q Query) ([]Product, error)
}

// Request asks for one report.
type Request struct {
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

// Generate builds the report for req.CustomerID: it loads the customer, then gathers their orders, payments
// and recommendations in parallel. It stops as soon as ctx is cancelled and returns an error wrapping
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

	// The group's context is a child of ctx: cancelling ctx cancels every query in the group. (It is also
	// cancelled when any query fails, so the others stop early instead of finishing work nobody will use.)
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
		rep.Recommendations, err = runStep(gctx, s, scenario.StepRecommendations, req.Knobs, func(ctx context.Context, q Query) ([]Product, error) {
			return s.store.Recommendations(ctx, id, q)
		})
		return err
	})
	if err := g.Wait(); err != nil {
		return Report{}, fmt.Errorf("gathering data for customer %d: %w", id, err)
	}
	return rep, nil
}

// runStep runs one step of a report, recording when it starts and how it ends.
func runStep[T any](ctx context.Context, s *Service, step scenario.Step, knobs scenario.Knobs, call func(context.Context, Query) (T, error)) (T, error) {
	s.hub.Emit(ctx, timeline.Event{Layer: timeline.LayerApp, Step: string(step), Kind: timeline.KindStart})
	v, err := call(ctx, Query{Delay: knobs.Delays[step].Std()})
	s.hub.EmitOutcome(ctx, timeline.LayerApp, string(step), err)
	return v, err
}
