package web

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/grocky/demos/go-cancellation/internal/timeline"
)

// ErrServerShutdown is the cause recorded when a run is still going when the server's drain period ends.
var ErrServerShutdown = errors.New("server shutting down")

// errShutdownRequested is why the server shuts down when asked through POST /api/admin/shutdown.
var errShutdownRequested = errors.New("shutdown requested through POST /api/admin/shutdown")

// finishTimeout bounds how long Serve waits, after cancelling the runs still in flight, for them to return.
const finishTimeout = 5 * time.Second

// ServeOptions shape how Serve runs and stops the server.
type ServeOptions struct {
	// DrainTimeout is how long runs in flight may keep going once shutdown starts, before they are cancelled.
	DrainTimeout time.Duration
	// AllowShutdown adds POST /api/admin/shutdown, which starts the same shutdown as a signal, so it can be
	// driven from the UI. Only requests from a loopback address are accepted.
	AllowShutdown bool
}

// Serve serves on l until ctx is done, then shuts down in two phases. Draining: new connections are
// refused and runs in flight carry on, for at most opts.DrainTimeout. Then cancelling: runs still going are
// cancelled with ErrServerShutdown as the cause, and Serve waits for them to return.
func (s *Server) Serve(ctx context.Context, l net.Listener, opts ServeOptions) error {
	ctx, requestShutdown := context.WithCancelCause(ctx)
	defer requestShutdown(nil)

	// http.Server.Shutdown stops accepting and waits, but never cancels a request in flight. Every request's
	// context derives from base instead of ctx, so the server decides when to cancel them: only once the drain
	// period is over.
	base, cancelBase := context.WithCancelCause(context.WithoutCancel(ctx))
	defer cancelBase(nil)

	h := s.Handler()
	if opts.AllowShutdown {
		mux := http.NewServeMux()
		mux.Handle("/", h)
		mux.HandleFunc("POST /api/admin/shutdown", func(w http.ResponseWriter, r *http.Request) {
			if !fromLoopback(r) {
				http.Error(w, "shutdown is only accepted from this machine", http.StatusForbidden)
				return
			}
			w.WriteHeader(http.StatusAccepted)
			fmt.Fprintln(w, "shutting down")
			requestShutdown(errShutdownRequested)
		})
		h = mux
	}
	srv := &http.Server{
		Handler:           h,
		ReadHeaderTimeout: 5 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return base },
	}

	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(l) }()
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}

	s.logger.Info("shutting down: draining", "drain", opts.DrainTimeout, "reason", context.Cause(ctx))
	s.announceDraining(ctx, opts.DrainTimeout)
	drainCtx, cancelDrain := context.WithTimeout(context.WithoutCancel(ctx), opts.DrainTimeout)
	defer cancelDrain()
	if err := srv.Shutdown(drainCtx); err != nil {
		s.logger.Warn("drain period over: cancelling runs still in flight")
		cancelBase(fmt.Errorf("%w: runs in flight got %s to finish", ErrServerShutdown, opts.DrainTimeout))
		finishCtx, cancelFinish := context.WithTimeout(context.WithoutCancel(ctx), finishTimeout)
		defer cancelFinish()
		if err := srv.Shutdown(finishCtx); err != nil {
			srv.Close()
			return fmt.Errorf("runs still going %s after they were cancelled: %w", finishTimeout, err)
		}
	}
	if err := <-errc; !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// announceDraining tells every run in flight, on its timeline, that the server is shutting down.
func (s *Server) announceDraining(ctx context.Context, drain time.Duration) {
	s.mu.Lock()
	ids := make([]string, 0, len(s.inFlight))
	for id := range s.inFlight {
		ids = append(ids, id)
	}
	s.mu.Unlock()
	for _, id := range ids {
		s.hub.Emit(timeline.WithRunID(ctx, id), timeline.Event{Layer: timeline.LayerHTTP, Kind: timeline.KindInfo,
			Message: fmt.Sprintf("server shutting down: draining. New runs are refused; this one has %s to finish", drain)})
	}
}

func fromLoopback(r *http.Request) bool {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return false
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
