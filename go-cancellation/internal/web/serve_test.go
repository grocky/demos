package web_test

import (
	"bufio"
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/grocky/demos/go-cancellation/internal/report"
	"github.com/grocky/demos/go-cancellation/internal/timeline"
	"github.com/grocky/demos/go-cancellation/internal/web"
)

// serving is a web.Server running Serve on a real listener, as the demo's `serve` command runs it.
type serving struct {
	url      string
	addr     string
	gen      *fakeGenerator
	shutdown context.CancelFunc // starts a shutdown, as a signal would
	done     chan struct{}      // closed when Serve returns
	err      error              // what Serve returned, once done is closed
}

// wait waits for Serve to return and returns its error.
func (s *serving) wait() error {
	<-s.done
	return s.err
}

func startServing(t *testing.T, release chan struct{}, opts web.ServeOptions) *serving {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen() error = %v", err)
	}
	hub := timeline.NewHub(10)
	gen := &fakeGenerator{hub: hub, release: release, gotReq: make(chan report.Request, 1), gotErr: make(chan error, 1)}
	ws := web.NewServer(gen, fakeActivity{}, hub, slog.New(slog.DiscardHandler))

	ctx, shutdown := context.WithCancel(t.Context())
	s := &serving{url: "http://" + l.Addr().String(), addr: l.Addr().String(), gen: gen, shutdown: shutdown, done: make(chan struct{})}
	go func() {
		defer close(s.done)
		s.err = ws.Serve(ctx, l, opts)
	}()
	t.Cleanup(func() {
		shutdown()
		<-s.done
	})
	return s
}

// startStreamingRun starts a run and returns its stream once the app's first event has arrived, so the run
// is known to be in flight.
func startStreamingRun(t *testing.T, s *serving) *bufio.Scanner {
	t.Helper()
	resp, err := http.Post(s.url+"/api/runs", "application/json", strings.NewReader(`{"scenario": "happy-path"}`))
	if err != nil {
		t.Fatalf("POST /api/runs error = %v", err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	lines := bufio.NewScanner(resp.Body)
	for lines.Scan() {
		l := decodeLine(t, lines.Bytes())
		if l.Type == "event" && l.Event.Layer == timeline.LayerApp {
			return lines
		}
	}
	t.Fatalf("stream ended before the run started (scan error %v)", lines.Err())
	return nil
}

// rest reads the remainder of a run's stream: its events, and its result line.
func rest(t *testing.T, lines *bufio.Scanner) (events []timeline.Event, result web.RunLine) {
	t.Helper()
	for lines.Scan() {
		l := decodeLine(t, lines.Bytes())
		if l.Type == "event" {
			events = append(events, *l.Event)
		} else {
			result = l
		}
	}
	return events, result
}

func waitUntilRefused(t *testing.T, addr string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		c, err := net.Dial("tcp", addr)
		if err != nil {
			return
		}
		c.Close()
		time.Sleep(10 * time.Millisecond)
	}
	t.Errorf("server still accepting connections 2s after shutdown started, want new runs refused")
}

func hasDrainingEvent(events []timeline.Event) bool {
	for _, e := range events {
		if e.Layer == timeline.LayerHTTP && e.Kind == timeline.KindInfo && strings.Contains(e.Message, "draining") {
			return true
		}
	}
	return false
}

func TestShutdownLetsInFlightRunsFinishWithinTheDrainTimeout(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	s := startServing(t, release, web.ServeOptions{DrainTimeout: 5 * time.Second})
	lines := startStreamingRun(t, s)

	s.shutdown()
	waitUntilRefused(t, s.addr)
	close(release) // the run finishes well within its drain time

	events, result := rest(t, lines)
	if result.Type != "result" || result.Error != "" {
		t.Errorf("result line = %+v, want the run to succeed", result)
	}
	if !hasDrainingEvent(events) {
		t.Errorf("events after shutdown started = %+v, want an http event saying the server is draining", events)
	}
	if err := s.wait(); err != nil {
		t.Errorf("Serve() = %v, want nil after a clean shutdown", err)
	}
}

func TestShutdownCancelsRunsStillGoingWhenTheDrainTimeoutEnds(t *testing.T) {
	t.Parallel()
	s := startServing(t, make(chan struct{}), web.ServeOptions{DrainTimeout: 200 * time.Millisecond})
	lines := startStreamingRun(t, s)

	s.shutdown()
	events, result := rest(t, lines)

	if err := <-s.gen.gotErr; !errors.Is(err, context.Canceled) {
		t.Errorf("generator's context ended with %v, want context.Canceled", err)
	}
	// The server cancelled the run, not the client: the client is still listening, so it is told why.
	if result.Type != "result" || !strings.HasPrefix(result.Cause, web.ErrServerShutdown.Error()) {
		t.Errorf("result line = %+v, want a result whose cause is the server shutting down", result)
	}
	for _, e := range events {
		if e.Kind == timeline.KindCancelled && strings.Contains(e.Message, "client closed") {
			t.Errorf("event %+v blames the client for the server's own shutdown", e)
		}
	}
	if err := s.wait(); err != nil {
		t.Errorf("Serve() = %v, want nil", err)
	}
}

func TestAdminShutdownEndpoint(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name         string
		allow        bool
		wantStatus   int
		wantShutdown bool
	}{
		{name: "not allowed", allow: false, wantStatus: http.StatusNotFound},
		{name: "allowed", allow: true, wantStatus: http.StatusAccepted, wantShutdown: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := startServing(t, nil, web.ServeOptions{DrainTimeout: time.Second, AllowShutdown: tc.allow})

			resp, err := http.Post(s.url+"/api/admin/shutdown", "", nil)
			if err != nil {
				t.Fatalf("POST /api/admin/shutdown error = %v", err)
			}
			resp.Body.Close()
			if resp.StatusCode != tc.wantStatus {
				t.Errorf("POST /api/admin/shutdown = %d, want %d", resp.StatusCode, tc.wantStatus)
			}

			select {
			case <-s.done:
				if !tc.wantShutdown {
					t.Errorf("Serve() returned %v, want it still serving", s.err)
				}
			case <-time.After(500 * time.Millisecond):
				if tc.wantShutdown {
					t.Errorf("Serve() still running 500ms after the shutdown request, want it shut down")
				}
			}
		})
	}
}
