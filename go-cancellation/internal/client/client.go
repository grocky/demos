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
	"strings"

	"github.com/grocky/demos/go-cancellation/internal/scenario"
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
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/api/scenarios", nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("listing scenarios: %w", err)
	}
	defer resp.Body.Close()
	if err := checkStatus(resp); err != nil {
		return nil, fmt.Errorf("listing scenarios: %w", err)
	}
	var out []scenario.Scenario
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("decoding scenarios: %w", err)
	}
	return out, nil
}

// Run starts a run and calls onLine for each line of its stream as it arrives. It returns the run ID once the
// stream ends. If ctx ends first, Run hangs up and returns an error wrapping ctx.Err().
func (c *Client) Run(ctx context.Context, start web.StartRunRequest, onLine func(web.RunLine)) (string, error) {
	body, err := json.Marshal(start)
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/api/runs", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")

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

func checkStatus(resp *http.Response) error {
	if resp.StatusCode == http.StatusOK {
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
