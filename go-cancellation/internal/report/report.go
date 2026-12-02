// Package report is the app layer of the demo: it generates a customer report from several database calls,
// and is where most of the interesting context handling (fan-out, timeouts, detached work) lives.
package report

import (
	"context"
	"fmt"
	"time"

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
	Customer Customer `json:"customer"`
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

// Generate builds the report for req.CustomerID. It stops as soon as ctx is cancelled and returns an error
// wrapping ctx.Err().
func (s *Service) Generate(ctx context.Context, req Request) (Report, error) {
	step := scenario.StepLoadCustomer
	s.hub.Emit(ctx, timeline.Event{Layer: timeline.LayerApp, Step: string(step), Kind: timeline.KindStart})
	c, err := s.store.LoadCustomer(ctx, req.CustomerID, Query{Delay: req.Knobs.Delays[step].Std()})
	s.hub.EmitOutcome(ctx, timeline.LayerApp, string(step), err)
	if err != nil {
		return Report{}, fmt.Errorf("loading customer %d: %w", req.CustomerID, err)
	}
	return Report{Customer: c}, nil
}
