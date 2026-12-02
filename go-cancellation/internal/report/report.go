// Package report is the app layer of the demo: it generates a customer report from several database calls,
// and is where most of the interesting context handling (fan-out, timeouts, detached work) lives.
package report

import (
	"context"
	"errors"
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
	s.emit(ctx, step, timeline.KindStart, nil)
	c, err := s.store.LoadCustomer(ctx, req.CustomerID, Query{Delay: req.Knobs.Delays[step].Std()})
	s.emitOutcome(ctx, step, err)
	if err != nil {
		return Report{}, fmt.Errorf("loading customer %d: %w", req.CustomerID, err)
	}
	return Report{Customer: c}, nil
}

// emitOutcome records how a step ended, telling cancellation apart from failure.
func (s *Service) emitOutcome(ctx context.Context, step scenario.Step, err error) {
	switch {
	case err == nil:
		s.emit(ctx, step, timeline.KindDone, nil)
	case ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)):
		s.emit(ctx, step, timeline.KindCancelled, err)
	default:
		s.emit(ctx, step, timeline.KindError, err)
	}
}

func (s *Service) emit(ctx context.Context, step scenario.Step, kind timeline.Kind, err error) {
	e := timeline.Event{Layer: timeline.LayerApp, Step: string(step), Kind: kind}
	if kind == timeline.KindCancelled {
		e.Err = ctx.Err().Error()
		if cause := context.Cause(ctx); cause != nil && cause != ctx.Err() {
			e.Cause = cause.Error()
		}
	} else if err != nil {
		e.Err = err.Error()
	}
	s.hub.Emit(ctx, e)
}
