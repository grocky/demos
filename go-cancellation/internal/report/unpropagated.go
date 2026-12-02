package report

// This file holds the app layer's deliberately wrong context handling, and nothing else. Each function is
// reachable only through a propagation knob, and is named in the scenario that shows its mistake. The
// correct path in report.go stays the default.

import (
	"context"

	"github.com/grocky/demos/go-cancellation/internal/timeline"
)

// dropContext is the mistake the dropped-context scenario shows: the store is handed context.Background()
// instead of ctx. It happens when a function gained a ctx parameter after it was written, and the calls
// inside it were never updated. It compiles, it works, and nothing the caller does can cancel the work any
// more: not a client hanging up, not a deadline.
func dropContext(ctx context.Context) context.Context {
	// Only the timeline's tags are carried over, so the orphaned work still shows on the run's timeline.
	// In real code they would be lost too, along with trace IDs and request-scoped loggers.
	return timeline.WithTagsOf(context.Background(), ctx)
}

// backgroundOnRequestContext is the mistake the request-ctx-in-background scenario shows: work that must
// outlive the request is handed the request's own context. It even has a timeout, so it looks careful. But
// an HTTP server cancels the request's context when the handler returns, which is right after this work is
// started, so it is cancelled before it can finish. The fix, in notifyInBackground, is one call:
// context.WithoutCancel.
func backgroundOnRequestContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, notifyTimeout)
}
