// Package client talks to the demo server from the command line. Its Run cancels the way a browser does: when
// its context ends it hangs up, and the server sees that as its request context being cancelled.
package client

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/grocky/demos/go-cancellation/internal/scenario"
	"github.com/grocky/demos/go-cancellation/internal/store"
	"github.com/grocky/demos/go-cancellation/internal/timeline"
	"github.com/grocky/demos/go-cancellation/internal/web"
)

// Client calls one demo server.
type Client struct {
	baseURL string
	http    *http.Client
}

// New returns a Client for the server at baseURL.
func New(baseURL string, hc *http.Client) *Client {
	return &Client{baseURL: strings.TrimRight(baseURL, "/"), http: hc}
}

// Scenarios returns the server's scenario catalog.
func (c *Client) Scenarios(ctx context.Context) ([]scenario.Scenario, error) {
	var out []scenario.Scenario
	if err := c.getJSON(ctx, "/api/scenarios", &out); err != nil {
		return nil, fmt.Errorf("listing scenarios: %w", err)
	}
	return out, nil
}

// Activity returns the demo's queries running on the Postgres server right now.
func (c *Client) Activity(ctx context.Context) ([]store.ActiveQuery, error) {
	var out []store.ActiveQuery
	if err := c.getJSON(ctx, "/api/db/activity", &out); err != nil {
		return nil, fmt.Errorf("reading database activity: %w", err)
	}
	return out, nil
}

// Runtime returns the server's gauges: goroutines, scoring, and the connection pool.
func (c *Client) Runtime(ctx context.Context) (web.Runtime, error) {
	var out web.Runtime
	if err := c.getJSON(ctx, "/api/runtime", &out); err != nil {
		return web.Runtime{}, fmt.Errorf("reading the server's gauges: %w", err)
	}
	return out, nil
}

// WaitForFinish polls a run's timeline every interval until its request has finished, and returns the events
// after the first seen ones: what happened on the server after this client stopped reading the stream.
func (c *Client) WaitForFinish(ctx context.Context, runID string, seen int, interval time.Duration) ([]timeline.Event, error) {
	return c.waitFor(ctx, runID, seen, interval, timeline.LayerHTTP)
}

// WaitForBackground polls a run's timeline every interval until the background work it started has
// finished, and returns the events after the first seen ones: what that work did after the response.
func (c *Client) WaitForBackground(ctx context.Context, runID string, seen int, interval time.Duration) ([]timeline.Event, error) {
	return c.waitFor(ctx, runID, seen, interval, timeline.LayerApp)
}

// BackgroundPending reports whether events show detached work that started but has not ended yet: work
// the run left going in the background when it answered.
func BackgroundPending(events []timeline.Event) bool {
	running := map[string]bool{}
	for _, e := range events {
		if e.Layer != timeline.LayerApp || !e.Detached || e.Step == "" {
			continue
		}
		switch e.Kind {
		case timeline.KindStart:
			running[e.Step] = true
		case timeline.KindDone, timeline.KindCancelled, timeline.KindError:
			running[e.Step] = false
		}
	}
	for _, r := range running {
		if r {
			return true
		}
	}
	return false
}

// waitFor polls a run's timeline until layer has recorded a finished event.
func (c *Client) waitFor(ctx context.Context, runID string, seen int, interval time.Duration, layer timeline.Layer) ([]timeline.Event, error) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		var events []timeline.Event
		if err := c.getJSON(ctx, "/api/runs/"+url.PathEscape(runID)+"/events", &events); err != nil {
			return nil, fmt.Errorf("reading run %s: %w", runID, err)
		}
		if slices.ContainsFunc(events, func(e timeline.Event) bool { return e.Layer == layer && e.Kind == timeline.KindFinished }) {
			return events[min(seen, len(events)):], nil
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("waiting for run %s to finish: %w", runID, ctx.Err())
		case <-ticker.C:
		}
	}
}

func (c *Client) getJSON(ctx context.Context, path string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+path, nil)
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return withContextErr(ctx, err)
	}
	defer resp.Body.Close()
	if err := checkStatus(resp); err != nil {
		return err
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

// DeadlineMargin is how much earlier than its own deadline the client asks the server to stop, so the
// server's answer has time to travel back before the client gives up. It must cover how long the server
// takes to stop once its deadline fires: about 100ms for a Postgres cancel request alone.
const DeadlineMargin = 500 * time.Millisecond

// RunOptions shape how a client starts a run.
type RunOptions struct {
	// PropagateDeadline sends ctx's deadline, less DeadlineMargin, to the server in web.DeadlineHeader. Without
	// it the server never learns the client's deadline: it only notices the client hanging up.
	PropagateDeadline bool
}

// Run starts a run and calls onLine for each line of its stream as it arrives. It returns the run ID once the
// stream ends. If ctx ends first, Run hangs up and returns an error wrapping ctx.Err().
func (c *Client) Run(ctx context.Context, start web.StartRunRequest, opts RunOptions, onLine func(web.RunLine)) (string, error) {
	body, err := json.Marshal(start)
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/api/runs", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	if d, ok := ctx.Deadline(); ok && opts.PropagateDeadline {
		req.Header.Set(web.DeadlineHeader, d.Add(-DeadlineMargin).Format(time.RFC3339Nano))
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return "", fmt.Errorf("starting run: %w", withContextErr(ctx, err))
	}
	defer resp.Body.Close()
	if err := checkStatus(resp); err != nil {
		return "", fmt.Errorf("starting run: %w", err)
	}
	runID := resp.Header.Get("X-Run-Id")

	lines := bufio.NewScanner(resp.Body)
	lines.Buffer(make([]byte, 64*1024), 1024*1024)
	for lines.Scan() {
		var l web.RunLine
		if err := json.Unmarshal(lines.Bytes(), &l); err != nil {
			return runID, fmt.Errorf("decoding stream line %q: %w", lines.Bytes(), err)
		}
		onLine(l)
	}
	if err := lines.Err(); err != nil {
		return runID, fmt.Errorf("reading run %s: %w", runID, withContextErr(ctx, err))
	}
	if err := ctx.Err(); err != nil {
		return runID, fmt.Errorf("reading run %s: %w", runID, err)
	}
	return runID, nil
}

// FormatEvent renders an event as one aligned line of the CLI's live timeline.
func FormatEvent(e timeline.Event) string {
	var detail []string
	for _, s := range []string{e.Err, prefixed("cause: ", e.Cause), e.Message} {
		if s != "" {
			detail = append(detail, s)
		}
	}
	if e.Orphaned {
		detail = append(detail, "(orphaned: nobody is waiting)")
	}
	if e.Detached {
		detail = append(detail, "(detached: outlives the caller on purpose)")
	}
	line := fmt.Sprintf("%6dms  %-6s  %-15s  %-9s  %s",
		e.Elapsed.Milliseconds(), e.Layer, e.Step, e.Kind, strings.Join(detail, " · "))
	return strings.TrimRight(line, " ")
}

func prefixed(prefix, s string) string {
	if s == "" {
		return ""
	}
	return prefix + s
}

// Shutdown asks the server to shut down gracefully, as a signal would. The server must have been started with
// --allow-shutdown.
func (c *Client) Shutdown(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/api/admin/shutdown", nil)
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("asking the server to shut down: %w", withContextErr(ctx, err))
	}
	defer resp.Body.Close()
	if err := checkStatus(resp); err != nil {
		return fmt.Errorf("asking the server to shut down (is it running with --allow-shutdown?): %w", err)
	}
	return nil
}

func checkStatus(resp *http.Response) error {
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	return fmt.Errorf("server returned %s: %s", resp.Status, strings.TrimSpace(string(msg)))
}

// withContextErr makes sure a failure caused by our own cancellation says so, whatever the transport
// reported.
func withContextErr(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil && !errors.Is(err, ctxErr) {
		return fmt.Errorf("%w: %w", ctxErr, err)
	}
	return err
}

// FormatScenario describes s for the terminal: its description, and its code excerpt next to that of the
// scenario it is paired with, if any.
func FormatScenario(s scenario.Scenario, paired *scenario.Scenario) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s\n  %s\n", s.Name, s.Description)
	if s.Code.File != "" {
		fmt.Fprintf(&b, "\n  %s:\n%s", s.Code.File, indent(s.Code.Lines, "    "))
	}
	if paired != nil && paired.Code.File != "" {
		fmt.Fprintf(&b, "\n  compare with %s, %s:\n%s", paired.Name, paired.Code.File, indent(paired.Code.Lines, "    "))
	}
	return b.String()
}

// indent prefixes every line of s, expanding tabs so the code lines up in any terminal.
func indent(s, prefix string) string {
	var b strings.Builder
	for l := range strings.Lines(strings.TrimRight(s, "\n") + "\n") {
		b.WriteString(prefix + strings.ReplaceAll(l, "\t", "    "))
	}
	return b.String()
}
