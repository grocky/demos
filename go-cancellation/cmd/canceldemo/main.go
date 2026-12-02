// Command canceldemo demonstrates Go context cancellation across a UI, an app layer and a database.
//
//	canceldemo serve       run the server and UI
//	canceldemo scenarios   list the scenarios
//	canceldemo run         run a scenario from the terminal; Ctrl-C cancels it
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/grocky/demos/go-cancellation/internal/client"
	"github.com/grocky/demos/go-cancellation/internal/report"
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
  scenarios   list the scenarios
  run         run a scenario from the terminal; Ctrl-C cancels it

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
	if err := fs.Parse(args); err != nil {
		return err
	}

	logger := slog.New(slog.NewTextHandler(stderr, nil))
	hub := timeline.NewHub(100)
	st, err := store.Open(ctx, *dbURL, store.Options{}, hub)
	if err != nil {
		return err
	}
	defer st.Close()

	srv := &http.Server{
		Addr:              *addr,
		Handler:           web.NewServer(report.NewService(st, hub), st, hub, logger).Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	logger.Info("serving", "url", "http://"+*addr)

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	logger.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("shutting down: %w", err)
	}
	if err := <-errc; !errors.Is(err, http.ErrServerClosed) {
		return err
	}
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
	for _, s := range scenarios {
		fmt.Fprintf(stdout, "%-24s %s\n", s.Name, s.Description)
	}
	return nil
}

func runScenario(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	fs.SetOutput(stderr)
	server := fs.String("server", defaultServer, "demo server URL")
	name := fs.String("scenario", "happy-path", "scenario to run (see `canceldemo scenarios`)")
	customer := fs.Int64("customer", 1, "customer ID to report on")
	knobs := fs.String("knobs", "", `knob overrides as JSON, e.g. '{"delays": {"load-customer": "5s"}}'`)
	cancelAfter := fs.Duration("cancel-after", 0, "cancel the run from the client after this long (0 = never)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	if *cancelAfter > 0 {
		t := time.AfterFunc(*cancelAfter, func() {
			cancel(fmt.Errorf("client gave up after --cancel-after=%s", *cancelAfter))
		})
		defer t.Stop()
	}

	start := web.StartRunRequest{Scenario: *name, CustomerID: *customer}
	if *knobs != "" {
		start.Knobs = json.RawMessage(*knobs)
	}

	began := time.Now()
	fmt.Fprintf(stdout, "%8s  %-6s  %-15s  %-9s  %s\n", "elapsed", "layer", "step", "what", "detail")
	runID, err := client.New(*server, &http.Client{}).Run(ctx, start, func(l web.RunLine) {
		switch {
		case l.Type == "event":
			fmt.Fprintln(stdout, client.FormatEvent(*l.Event))
		case l.Error != "":
			cause := ""
			if l.Cause != "" {
				cause = " (cause: " + l.Cause + ")"
			}
			fmt.Fprintf(stdout, "\nrun failed: %s%s\n", l.Error, cause)
		default:
			fmt.Fprintf(stdout, "\nreport for %s\n", l.Report.Customer.Name)
		}
	})

	if ctx.Err() != nil {
		// Cancelling is the point of the demo, not a failure of the command.
		fmt.Fprintln(stdout, client.FormatEvent(timeline.Event{
			Elapsed: time.Since(began), Layer: timeline.LayerClient, Kind: timeline.KindCancelled,
			Err: ctx.Err().Error(), Cause: context.Cause(ctx).Error(), Message: "hung up on the server",
		}))
		fmt.Fprintf(stdout, "\nrun %s cancelled by the client\n", runID)
		return nil
	}
	return err
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
