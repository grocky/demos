// Command canceldemo demonstrates Go context cancellation across a UI, an app layer and a database.
//
//	canceldemo serve       run the server and UI
//	canceldemo scenarios   list the scenarios
//	canceldemo run         run a scenario from the terminal; Ctrl-C cancels it
//	canceldemo watch-db    show the demo's queries running on Postgres, live
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/grocky/demos/go-cancellation/internal/client"
	"github.com/grocky/demos/go-cancellation/internal/load"
	"github.com/grocky/demos/go-cancellation/internal/report"
	"github.com/grocky/demos/go-cancellation/internal/scenario"
	"github.com/grocky/demos/go-cancellation/internal/scoring"
	"github.com/grocky/demos/go-cancellation/internal/store"
	"github.com/grocky/demos/go-cancellation/internal/timeline"
	"github.com/grocky/demos/go-cancellation/internal/web"
)

const (
	defaultDatabaseURL = "postgres://demo:demo@localhost:54329/canceldemo?sslmode=disable"
	defaultServer      = "http://localhost:8080"
)

const usage = `usage: canceldemo <command> [flags]

commands:
  serve       run the server and UI
  scenarios   list the scenarios; "scenarios NAME" shows one, with its code and its pair's
  run         run a scenario from the terminal; Ctrl-C cancels it
  watch-db    show the demo's queries running on Postgres, live
  load        hit the server with a burst of runs that all hang up, and time a healthy run alongside

Run "canceldemo <command> -h" for a command's flags.
`

func main() {
	// The root context: cancelled by Ctrl-C or SIGTERM. For `serve` it starts a graceful shutdown; for `run`
	// it is the client cancelling.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "canceldemo:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return errors.New("no command given")
	}
	switch cmd, rest := args[0], args[1:]; cmd {
	case "serve":
		return serve(ctx, rest, stderr)
	case "scenarios":
		return listScenarios(ctx, rest, stdout, stderr)
	case "run":
		return runScenario(ctx, rest, stdout, stderr)
	case "watch-db":
		return watchDB(ctx, rest, stdout, stderr)
	case "load":
		return runLoad(ctx, rest, stdout, stderr)
	case "help", "-h", "--help":
		fmt.Fprint(stdout, usage)
		return nil
	default:
		fmt.Fprint(stderr, usage)
		return fmt.Errorf("unknown command %q", cmd)
	}
}

func serve(ctx context.Context, args []string, stderr io.Writer) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	fs.SetOutput(stderr)
	addr := fs.String("addr", "localhost:8080", "address to listen on")
	dbURL := fs.String("db-url", envOr("CANCELDEMO_DATABASE_URL", defaultDatabaseURL), "Postgres URL")
	drain := fs.Duration("drain-timeout", 5*time.Second, "on shutdown, how long runs in flight may finish before they are cancelled")
	maxOpenConns := fs.Int("max-open-conns", 5, "cap on the database connection pool; 0 means no cap")
	allowShutdown := fs.Bool("allow-shutdown", false, "accept POST /api/admin/shutdown from this machine, to shut down from the UI or CLI")
	if err := fs.Parse(args); err != nil {
		return err
	}

	logger := slog.New(slog.NewTextHandler(stderr, nil))
	hub := timeline.NewHub(100)
	st, err := store.Open(ctx, *dbURL, store.Options{MaxOpenConns: *maxOpenConns}, hub)
	if err != nil {
		return err
	}
	defer st.Close()

	l, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	logger.Info("serving", "url", "http://"+l.Addr().String(), "allow_shutdown", *allowShutdown)
	svc := report.NewService(st, scoring.Scorer{}, hub)
	ws := web.NewServer(svc, st, hub, logger)
	err = ws.Serve(ctx, l, web.ServeOptions{DrainTimeout: *drain, AllowShutdown: *allowShutdown})
	// Background work, such as notifications, outlives the requests that started it: let it finish before
	// the database pool closes under it.
	svc.Wait()
	if err != nil {
		return err
	}
	logger.Info("shut down")
	return nil
}

func listScenarios(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("scenarios", flag.ContinueOnError)
	fs.SetOutput(stderr)
	server := fs.String("server", defaultServer, "demo server URL")
	if err := fs.Parse(args); err != nil {
		return err
	}
	scenarios, err := client.New(*server, &http.Client{}).Scenarios(ctx)
	if err != nil {
		return err
	}
	if fs.NArg() == 0 {
		for _, s := range scenarios {
			fmt.Fprintf(stdout, "%-26s %s\n", s.Name, s.Description)
		}
		return nil
	}
	// One scenario in full: its code, next to the code of the scenario it is paired with.
	byName := map[string]scenario.Scenario{}
	for _, s := range scenarios {
		byName[s.Name] = s
	}
	s, ok := byName[fs.Arg(0)]
	if !ok {
		return fmt.Errorf("unknown scenario %q", fs.Arg(0))
	}
	var paired *scenario.Scenario
	if p, ok := byName[s.PairedWith]; ok {
		paired = &p
	}
	fmt.Fprint(stdout, client.FormatScenario(s, paired))
	return nil
}

func runScenario(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	fs.SetOutput(stderr)
	server := fs.String("server", defaultServer, "demo server URL")
	name := fs.String("scenario", "happy-path", "scenario to run (see `canceldemo scenarios`)")
	customer := fs.Int64("customer", 1, "customer ID to report on")
	knobs := fs.String("knobs", "", `knob overrides as JSON, e.g. '{"delays": {"load-customer": "5s"}}'`)
	cancelAfter := fs.Duration("cancel-after", 0, "cancel the run from the client after this long\n(default: the scenario's clientCancelAfter; 0 = never)")
	timeout := fs.Duration("timeout", 0, "give up on the run after this long\n(default: the scenario's clientTimeout; 0 = wait)")
	shutdownAfter := fs.Duration("shutdown-server-after", 0, "ask the server to shut down after this long; it must run with --allow-shutdown\n(default: the scenario's shutdownServerAfter; 0 = never)")
	propagate := fs.Bool("propagate-deadline", false, "send the --timeout deadline to the server in "+web.DeadlineHeader+"\n(default: the scenario's propagateDeadline)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	c := client.New(*server, &http.Client{})

	sk, err := scenarioKnobs(ctx, c, *name, *knobs)
	if err != nil {
		return err
	}
	if !flagSet(fs, "cancel-after") {
		*cancelAfter = sk.ClientCancelAfter.Std()
	}
	if !flagSet(fs, "timeout") {
		*timeout = sk.ClientTimeout.Std()
	}
	if !flagSet(fs, "propagate-deadline") {
		*propagate = sk.PropagateDeadline
	}
	if !flagSet(fs, "shutdown-server-after") {
		*shutdownAfter = sk.ShutdownServerAfter.Std()
	}

	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	if *timeout > 0 {
		var cancelTimeout context.CancelFunc
		ctx, cancelTimeout = context.WithTimeoutCause(ctx, *timeout, fmt.Errorf("client gave up after its own %s timeout", *timeout))
		defer cancelTimeout()
	}
	if *cancelAfter > 0 {
		t := time.AfterFunc(*cancelAfter, func() {
			cancel(fmt.Errorf("client gave up after %s", *cancelAfter))
		})
		defer t.Stop()
	}

	start := web.StartRunRequest{Scenario: *name, CustomerID: *customer}
	if *knobs != "" {
		start.Knobs = json.RawMessage(*knobs)
	}

	began := time.Now()
	seen := 0
	var streamed []timeline.Event
	fmt.Fprintf(stdout, "%8s  %-6s  %-15s  %-9s  %s\n", "elapsed", "layer", "step", "what", "detail")
	if *shutdownAfter > 0 {
		// The shutdown request runs alongside the stream and prints to the same output.
		stdout = &lockedWriter{w: stdout}
		asked := make(chan struct{})
		t := time.AfterFunc(*shutdownAfter, func() {
			defer close(asked)
			msg := "asked the server to shut down"
			// The request to shut down is not part of the run: it must not be cancelled with it.
			if err := c.Shutdown(context.WithoutCancel(ctx)); err != nil {
				msg = err.Error()
			}
			fmt.Fprintln(stdout, client.FormatEvent(timeline.Event{
				Elapsed: time.Since(began), Layer: timeline.LayerClient, Kind: timeline.KindInfo, Message: msg}))
		})
		defer func() {
			if !t.Stop() {
				<-asked
			}
		}()
	}
	runID, err := c.Run(ctx, start, client.RunOptions{PropagateDeadline: *propagate}, func(l web.RunLine) {
		switch {
		case l.Type == "event":
			seen++
			streamed = append(streamed, *l.Event)
			fmt.Fprintln(stdout, client.FormatEvent(*l.Event))
		case l.Error != "":
			cause := ""
			if l.Cause != "" {
				cause = " (cause: " + l.Cause + ")"
			}
			fmt.Fprintf(stdout, "\nrun failed: %s%s\n", l.Error, cause)
		default:
			r := l.Report
			fmt.Fprintf(stdout, "\nreport for %s: %d orders, %d payments, %d recommendations",
				r.Customer.Name, len(r.Orders), len(r.Payments), len(r.Recommendations))
			if len(r.Skipped) > 0 {
				fmt.Fprintf(stdout, " (left out, timed out: %v)", r.Skipped)
			}
			fmt.Fprintln(stdout)
		}
	})
	// Read now: a timeout that has not fired yet will fire later, after the run is over.
	if ctx.Err() == nil {
		if err != nil || !client.BackgroundPending(streamed) {
			return err
		}
		// The run answered but left work going in the background: show what became of it.
		bgCtx, cancelBg := context.WithTimeout(ctx, 30*time.Second)
		defer cancelBg()
		after, err := c.WaitForBackground(bgCtx, runID, seen, 200*time.Millisecond)
		if err != nil {
			return err
		}
		fmt.Fprintf(stdout, "\nin the background, after the response (from GET /api/runs/%s/events):\n", runID)
		for _, e := range after {
			fmt.Fprintln(stdout, client.FormatEvent(e))
		}
		return nil
	}

	// Cancelling is the point of the demo, not a failure of the command.
	fmt.Fprintln(stdout, client.FormatEvent(timeline.Event{
		Elapsed: time.Since(began), Layer: timeline.LayerClient, Kind: timeline.KindCancelled,
		Err: ctx.Err().Error(), Cause: context.Cause(ctx).Error(), Message: "hung up on the server",
	}))
	if runID == "" {
		return nil
	}

	// The server kept recording after we hung up. Fetching that is new work that must not inherit the
	// cancellation we just caused, so it gets a detached context with its own time limit.
	afterCtx, cancelAfterCtx := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancelAfterCtx()
	after, err := c.WaitForFinish(afterCtx, runID, seen, 200*time.Millisecond)
	if err != nil {
		return err
	}
	fmt.Fprintf(stdout, "\nafter the client hung up (from GET /api/runs/%s/events):\n", runID)
	for _, e := range after {
		fmt.Fprintln(stdout, client.FormatEvent(e))
	}
	return nil
}

// scenarioKnobs returns the named scenario's knobs with overrides applied, for the ones the client acts on.
func scenarioKnobs(ctx context.Context, c *client.Client, name, overrides string) (scenario.Knobs, error) {
	scenarios, err := c.Scenarios(ctx)
	if err != nil {
		return scenario.Knobs{}, err
	}
	for _, s := range scenarios {
		if s.Name == name {
			return s.Knobs.WithOverrides(json.RawMessage(overrides))
		}
	}
	return scenario.Knobs{}, fmt.Errorf("unknown scenario %q (see `canceldemo scenarios`)", name)
}

// lockedWriter serialises writes from more than one goroutine.
type lockedWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}

func watchDB(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("watch-db", flag.ContinueOnError)
	fs.SetOutput(stderr)
	server := fs.String("server", defaultServer, "demo server URL")
	every := fs.Duration("every", 250*time.Millisecond, "how often to poll")
	if err := fs.Parse(args); err != nil {
		return err
	}
	c := client.New(*server, &http.Client{})
	fmt.Fprintln(stdout, "queries running on Postgres (Ctrl-C to stop)")

	ticker := time.NewTicker(*every)
	defer ticker.Stop()
	last := ""
	for {
		queries, err := c.Activity(ctx)
		if err != nil && ctx.Err() == nil {
			return err
		}
		line := "  (none)"
		if len(queries) > 0 {
			var b strings.Builder
			for _, q := range queries {
				fmt.Fprintf(&b, "  [pid %d, %.1fs] %s", q.PID, q.Running.Seconds(), oneLine(q.Query, 60))
			}
			line = b.String()
		}
		// Only print when the set of queries changes or they are still running, to keep the screen readable.
		if line != last || len(queries) > 0 {
			fmt.Fprintf(stdout, "%s %s\n", time.Now().Format("15:04:05.000"), line)
			last = line
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func runLoad(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("load", flag.ContinueOnError)
	fs.SetOutput(stderr)
	server := fs.String("server", defaultServer, "demo server URL")
	cfg := load.Config{ProbeKnobs: load.WithoutDelays()}
	fs.StringVar(&cfg.Scenario, "scenario", "dropped-context", "scenario to run in the burst; compare with client-abort")
	fs.IntVar(&cfg.Concurrency, "concurrency", 20, "how many runs the burst starts at once")
	fs.DurationVar(&cfg.CancelAfter, "cancel-after", 500*time.Millisecond, "when every run in the burst hangs up")
	fs.StringVar(&cfg.Probe, "healthy", "happy-path", "scenario the healthy probe runs, with every delay set to zero")
	fs.DurationVar(&cfg.ProbeEvery, "healthy-every", time.Second, "how often the healthy probe runs")
	fs.DurationVar(&cfg.Duration, "duration", 30*time.Second, "how long to keep probing after the burst")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if cfg.Concurrency < 1 || cfg.CancelAfter <= 0 || cfg.ProbeEvery <= 0 || cfg.Duration < cfg.ProbeEvery {
		return errors.New("--concurrency, --cancel-after and --healthy-every must be positive, and --duration at least --healthy-every")
	}
	c := client.New(*server, &http.Client{})

	fmt.Fprintf(stdout, "healthy probe: %s with no delays, every %s\n", cfg.Probe, cfg.ProbeEvery)
	fmt.Fprintf(stdout, "burst: %d x %s, each hanging up after %s\n\n", cfg.Concurrency, cfg.Scenario, cfg.CancelAfter)
	fmt.Fprintf(stdout, "%8s  %10s  %s\n", "at", "probe took", "connection pool")
	// Probes stuck behind the same backlog all finish together, in any order. Hold each one back until the
	// probes scheduled before it are printed, so the table reads in time order.
	held := map[int]load.Probe{}
	next := 0
	err := load.Run(ctx, c, cfg, func(p load.Probe) {
		held[p.Seq] = p
		for {
			p, ok := held[next]
			if !ok {
				return
			}
			delete(held, next)
			next++
			printProbe(ctx, stdout, c, p)
		}
	})
	if errors.Is(err, context.Canceled) && ctx.Err() != nil {
		return nil // Ctrl-C: the user stopped it
	}
	return err
}

// printProbe prints one probe's line, with the connection pool as it is now.
func printProbe(ctx context.Context, stdout io.Writer, c *client.Client, p load.Probe) {
	at := "before"
	if !p.Baseline {
		at = fmt.Sprintf("%.1fs", p.At.Seconds())
	}
	took := p.Latency.Round(time.Millisecond).String()
	if p.Err != nil {
		took += " (failed: " + p.Err.Error() + ")"
	}
	pool := "?"
	if r, err := c.Runtime(ctx); err == nil {
		pool = fmt.Sprintf("%d of %d in use, %d waits so far (%.1fs in all)",
			r.Pool.InUse, r.Pool.Open, r.Pool.WaitCount, r.Pool.WaitDuration.Seconds())
	}
	fmt.Fprintf(stdout, "%8s  %10s  %s\n", at, took, pool)
}

func oneLine(s string, limit int) string {
	s = strings.Join(strings.Fields(s), " ")
	if len(s) > limit {
		return s[:limit] + "…"
	}
	return s
}

func flagSet(fs *flag.FlagSet, name string) bool {
	set := false
	fs.Visit(func(f *flag.Flag) { set = set || f.Name == name })
	return set
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
