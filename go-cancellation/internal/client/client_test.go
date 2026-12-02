package client_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/grocky/demos/go-cancellation/internal/client"
	"github.com/grocky/demos/go-cancellation/internal/scenario"
	"github.com/grocky/demos/go-cancellation/internal/timeline"
	"github.com/grocky/demos/go-cancellation/internal/web"
)

func TestRunDeliversEachLineAsItArrives(t *testing.T) {
	t.Parallel()
	var gotBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		w.Header().Set("X-Run-Id", "run-1")
		fmt.Fprintln(w, `{"type":"event","event":{"layer":"http","kind":"start","elapsed":0}}`)
		fmt.Fprintln(w, `{"type":"result","report":{"customer":{"id":1,"name":"Ada Lovelace"}}}`)
	}))
	t.Cleanup(srv.Close)

	var lines []web.RunLine
	c := client.New(srv.URL, srv.Client())
	runID, err := c.Run(t.Context(), web.StartRunRequest{Scenario: "happy-path"}, client.RunOptions{}, func(l web.RunLine) {
		lines = append(lines, l)
	})
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if runID != "run-1" {
		t.Errorf("Run() run ID = %q, want %q", runID, "run-1")
	}
	if !strings.Contains(gotBody, `"scenario":"happy-path"`) {
		t.Errorf("server received body %s, want it to name the scenario", gotBody)
	}
	if len(lines) != 2 || lines[0].Event.Layer != timeline.LayerHTTP || lines[1].Report.Customer.Name != "Ada Lovelace" {
		t.Errorf("Run() delivered %+v, want the event then the result", lines)
	}
}

func TestRunReportsServerRejections(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "unknown scenario nope", http.StatusBadRequest)
	}))
	t.Cleanup(srv.Close)

	_, err := client.New(srv.URL, srv.Client()).Run(t.Context(), web.StartRunRequest{Scenario: "nope"}, client.RunOptions{}, func(web.RunLine) {})
	if err == nil || !strings.Contains(err.Error(), "unknown scenario nope") {
		t.Errorf("Run() error = %v, want the server's message", err)
	}
}

func TestRunStopsWhenItsContextIsCancelled(t *testing.T) {
	t.Parallel()
	serverSawHangUp := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, `{"type":"event","event":{"layer":"http","kind":"start","elapsed":0}}`)
		http.NewResponseController(w).Flush()
		<-r.Context().Done()
		close(serverSawHangUp)
	}))
	t.Cleanup(srv.Close)

	ctx, cancel := context.WithCancel(t.Context())
	_, err := client.New(srv.URL, srv.Client()).Run(ctx, web.StartRunRequest{Scenario: "happy-path"}, client.RunOptions{}, func(web.RunLine) {
		cancel() // give up as soon as the first line arrives
	})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("Run() error = %v, want context.Canceled", err)
	}
	select {
	case <-serverSawHangUp:
	case <-time.After(2 * time.Second):
		t.Errorf("server's request context was not cancelled within 2s of the client giving up")
	}
}

func TestRunPropagatesItsDeadlineOnlyWhenAsked(t *testing.T) {
	t.Parallel()
	deadline := time.Now().Add(time.Minute).Round(time.Millisecond)
	tests := []struct {
		name      string
		deadline  time.Time // zero = the context has none
		propagate bool
		want      string
	}{
		{name: "deadline kept to itself", deadline: deadline, propagate: false, want: ""},
		{name: "deadline sent, a margin early so the answer can travel back", deadline: deadline, propagate: true,
			want: deadline.Add(-client.DeadlineMargin).Format(time.RFC3339Nano)},
		{name: "no deadline to send", propagate: true, want: ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := make(chan string, 1)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				got <- r.Header.Get(web.DeadlineHeader)
			}))
			t.Cleanup(srv.Close)

			ctx := t.Context()
			if !tc.deadline.IsZero() {
				var cancel context.CancelFunc
				ctx, cancel = context.WithDeadline(ctx, tc.deadline)
				defer cancel()
			}
			if _, err := client.New(srv.URL, srv.Client()).Run(ctx, web.StartRunRequest{Scenario: "happy-path"},
				client.RunOptions{PropagateDeadline: tc.propagate}, func(web.RunLine) {}); err != nil {
				t.Fatalf("Run() error = %v", err)
			}
			if h := <-got; h != tc.want {
				t.Errorf("server received %s %q, want %q", web.DeadlineHeader, h, tc.want)
			}
		})
	}
}

func TestShutdownAsksTheServerToShutDown(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		status  int
		wantErr bool
	}{
		{name: "accepted", status: http.StatusAccepted},
		{name: "not enabled on the server", status: http.StatusNotFound, wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var got string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				got = r.Method + " " + r.URL.Path
				w.WriteHeader(tc.status)
			}))
			t.Cleanup(srv.Close)

			err := client.New(srv.URL, srv.Client()).Shutdown(t.Context())
			if (err != nil) != tc.wantErr {
				t.Errorf("Shutdown() error = %v, want error: %v", err, tc.wantErr)
			}
			if got != "POST /api/admin/shutdown" {
				t.Errorf("server received %q, want POST /api/admin/shutdown", got)
			}
		})
	}
}

func TestBackgroundPending(t *testing.T) {
	t.Parallel()
	start := func(step string) timeline.Event {
		return timeline.Event{Layer: timeline.LayerApp, Step: step, Kind: timeline.KindStart, Detached: true}
	}
	done := func(step string) timeline.Event {
		return timeline.Event{Layer: timeline.LayerApp, Step: step, Kind: timeline.KindDone, Detached: true}
	}
	tests := []struct {
		name   string
		events []timeline.Event
		want   bool
	}{
		{name: "nothing detached", events: []timeline.Event{{Layer: timeline.LayerApp, Step: "orders", Kind: timeline.KindStart}}},
		{name: "detached work that finished within the request", events: []timeline.Event{start("audit"), done("audit")}},
		{name: "a detached note is not work under way", events: []timeline.Event{
			{Layer: timeline.LayerApp, Step: "cleanup", Kind: timeline.KindInfo, Detached: true}}},
		{name: "detached work still going", events: []timeline.Event{start("audit"), done("audit"), start("notify")}, want: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := client.BackgroundPending(tc.events); got != tc.want {
				t.Errorf("BackgroundPending(%+v) = %v, want %v", tc.events, got, tc.want)
			}
		})
	}
}

func TestWaitForBackgroundReturnsWhatHappenedAfterTheResponse(t *testing.T) {
	t.Parallel()
	var polls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		events := `[{"layer":"http","kind":"finished","elapsed":0},{"layer":"app","step":"notify","kind":"start","detached":true,"elapsed":0}`
		if polls.Add(1) > 2 {
			events += `,{"layer":"app","step":"notify","kind":"cancelled","detached":true,"elapsed":1},{"layer":"app","kind":"finished","detached":true,"elapsed":1}`
		}
		fmt.Fprint(w, events+"]")
	}))
	t.Cleanup(srv.Close)

	got, err := client.New(srv.URL, srv.Client()).WaitForBackground(t.Context(), "run-1", 2, time.Millisecond)
	if err != nil {
		t.Fatalf("WaitForBackground() error = %v", err)
	}
	if len(got) != 2 || got[0].Kind != timeline.KindCancelled || got[1].Kind != timeline.KindFinished {
		t.Errorf("WaitForBackground() = %+v, want the notification's outcome and the background finished event", got)
	}
}

func TestFormatEvent(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		event timeline.Event
		want  string
	}{
		{
			name:  "start",
			event: timeline.Event{Elapsed: 1500 * time.Millisecond, Layer: timeline.LayerDB, Step: "orders", Kind: timeline.KindStart},
			want:  "  1500ms  db      orders           start",
		},
		{
			name: "cancelled with cause and message",
			event: timeline.Event{Elapsed: 2 * time.Millisecond, Layer: timeline.LayerApp, Step: "orders", Kind: timeline.KindCancelled,
				Err: "context canceled", Cause: "client went away", Message: "ERROR: canceling statement"},
			want: "     2ms  app     orders           cancelled  context canceled · cause: client went away · ERROR: canceling statement",
		},
		{
			name:  "orphaned",
			event: timeline.Event{Elapsed: 8 * time.Second, Layer: timeline.LayerDB, Step: "orders", Kind: timeline.KindDone, Orphaned: true},
			want:  "  8000ms  db      orders           done       (orphaned: nobody is waiting)",
		},
		{
			name:  "detached",
			event: timeline.Event{Elapsed: 2600 * time.Millisecond, Layer: timeline.LayerApp, Step: "audit", Kind: timeline.KindDone, Detached: true},
			want:  "  2600ms  app     audit            done       (detached: outlives the caller on purpose)",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := client.FormatEvent(tc.event); got != tc.want {
				t.Errorf("FormatEvent(%+v) =\n%q\nwant\n%q", tc.event, got, tc.want)
			}
		})
	}
}

func TestWaitForFinishReturnsTheEventsTheClientMissed(t *testing.T) {
	t.Parallel()
	var polls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/runs/run-1/events" {
			http.NotFound(w, r)
			return
		}
		n := polls.Add(1)
		events := `{"layer":"http","kind":"start"},{"layer":"db","kind":"start","step":"orders"},{"layer":"db","kind":"cancelled","step":"orders"}`
		if n >= 3 {
			events += `,{"layer":"http","kind":"finished"}`
		}
		fmt.Fprint(w, "["+events+"]")
	}))
	t.Cleanup(srv.Close)

	// The client saw the first two events on the stream before it hung up.
	got, err := client.New(srv.URL, srv.Client()).WaitForFinish(t.Context(), "run-1", 2, time.Millisecond)
	if err != nil {
		t.Fatalf("WaitForFinish() error = %v", err)
	}
	if len(got) != 2 || got[0].Kind != timeline.KindCancelled || got[1].Kind != timeline.KindFinished {
		t.Errorf("WaitForFinish() = %+v, want the db cancelled event then the finished event", got)
	}
	if n := polls.Load(); n != 3 {
		t.Errorf("server was polled %d times, want 3 (until the run finished)", n)
	}
}

func TestWaitForFinishGivesUpWithItsContext(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `[{"layer":"http","kind":"start"}]`) // never finishes
	}))
	t.Cleanup(srv.Close)

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	_, err := client.New(srv.URL, srv.Client()).WaitForFinish(ctx, "run-1", 0, time.Millisecond)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("WaitForFinish() error = %v, want context.DeadlineExceeded", err)
	}
}

func TestActivity(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `[{"pid":42,"query":"SELECT pg_sleep(10)","running":1500000000}]`)
	}))
	t.Cleanup(srv.Close)

	got, err := client.New(srv.URL, srv.Client()).Activity(t.Context())
	if err != nil {
		t.Fatalf("Activity() error = %v", err)
	}
	if len(got) != 1 || got[0].PID != 42 || got[0].Running != 1500*time.Millisecond {
		t.Errorf("Activity() = %+v, want pid 42 running for 1.5s", got)
	}
}

func TestRuntime(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/runtime" {
			http.NotFound(w, r)
			return
		}
		fmt.Fprint(w, `{"goroutines":12,"scoring":{"busy":1,"goroutines":2},"pool":{"open":5,"inUse":5,"idle":0,"waitCount":7,"waitDuration":3000000000}}`)
	}))
	t.Cleanup(srv.Close)

	got, err := client.New(srv.URL, srv.Client()).Runtime(t.Context())
	if err != nil {
		t.Fatalf("Runtime() error = %v", err)
	}
	want := web.PoolStats{Open: 5, InUse: 5, WaitCount: 7, WaitDuration: 3 * time.Second}
	if got.Goroutines != 12 || got.Pool != want {
		t.Errorf("Runtime() = %+v, want 12 goroutines and pool %+v", got, want)
	}
}

func TestFormatScenario(t *testing.T) {
	t.Parallel()
	mistake := scenario.Scenario{Name: "severed-chain", Description: "A fresh root.", PairedWith: "severed-chain-fixed",
		Code: scenario.CodeExcerpt{File: "internal/web/unpropagated.go", Lines: "return context.WithTimeout(context.Background(), d)"}}
	fix := scenario.Scenario{Name: "severed-chain-fixed", Description: "Derived.",
		Code: scenario.CodeExcerpt{File: "internal/web/web.go", Lines: "ctx, cancel = context.WithTimeout(ctx, d)"}}
	tests := []struct {
		name   string
		s      scenario.Scenario
		paired *scenario.Scenario
		want   string
	}{
		{name: "unpaired, no code", s: scenario.Scenario{Name: "request-timeout", Description: "Times out."},
			want: "request-timeout\n  Times out.\n"},
		{name: "paired", s: mistake, paired: &fix, want: `severed-chain
  A fresh root.

  internal/web/unpropagated.go:
    return context.WithTimeout(context.Background(), d)

  compare with severed-chain-fixed, internal/web/web.go:
    ctx, cancel = context.WithTimeout(ctx, d)
`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := client.FormatScenario(tc.s, tc.paired); got != tc.want {
				t.Errorf("FormatScenario() =\n%s\nwant:\n%s", got, tc.want)
			}
		})
	}
}
