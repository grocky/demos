package web

// This file holds the HTTP layer's deliberately wrong context handling, and nothing else. It is reachable
// only through the http-app propagation knob. The correct path in web.go stays the default.

import (
	"context"

	"github.com/grocky/demos/go-cancellation/internal/timeline"
)

// withTimeoutOnNewRoot is the mistake the severed-chain scenario shows: someone "adds a timeout" around the
// app call, starting from context.Background() instead of ctx. The timeout works, so it looks right, but the
// chain is severed: the client hanging up and the server's own request timeout no longer reach the app.
// The fix, ModeDerivedTimeout, is the same call with ctx as the parent.
func withTimeoutOnNewRoot(ctx context.Context) (context.Context, context.CancelFunc) {
	// Only the timeline's tags are carried over, so the run's work still shows on its timeline.
	return context.WithTimeout(timeline.WithTagsOf(context.Background(), ctx), appCallTimeout)
}
