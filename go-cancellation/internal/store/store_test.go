package store_test

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/grocky/demos/go-cancellation/internal/report"
	"github.com/grocky/demos/go-cancellation/internal/store"
	"github.com/grocky/demos/go-cancellation/internal/timeline"
)

// openTestStore connects to the Postgres started by `make db-up`. Each test passes its own application name so
// that its pg_stat_activity checks only see its own queries, even when tests run in parallel.
func openTestStore(t *testing.T, appName string) (*store.Store, *timeline.Hub) {
	t.Helper()
	url := os.Getenv("CANCELDEMO_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("CANCELDEMO_TEST_DATABASE_URL not set; run `make test-integration`")
	}
	hub := timeline.NewHub(10)
	s, err := store.Open(t.Context(), url, store.Options{ApplicationName: appName}, hub)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s, hub
}

func TestLoadCustomer(t *testing.T) {
	t.Parallel()
	s, _ := openTestStore(t, "canceldemo-test-load")

	tests := []struct {
		name    string
		id      int64
		want    report.Customer
		wantErr error
	}{
		{name: "existing customer", id: 1, want: report.Customer{ID: 1, Name: "Ada Lovelace"}},
		{name: "missing customer", id: 999, wantErr: store.ErrNotFound},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := s.LoadCustomer(t.Context(), tc.id, report.Query{Delay: 10 * time.Millisecond})
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("LoadCustomer(%d) error = %v, want %v", tc.id, err, tc.wantErr)
			}
			if got != tc.want {
				t.Errorf("LoadCustomer(%d) = %+v, want %+v", tc.id, got, tc.want)
			}
		})
	}
}

func TestReportDataQueries(t *testing.T) {
	t.Parallel()
	s, _ := openTestStore(t, "canceldemo-test-report-data")
	q := report.Query{Delay: 200 * time.Millisecond}

	tests := []struct {
		name string
		call func(ctx context.Context) (any, error)
		want any
	}{
		{
			name: "orders",
			call: func(ctx context.Context) (any, error) { return s.Orders(ctx, 1, q) },
			want: []report.Order{{ID: 101, TotalCents: 4200}, {ID: 102, TotalCents: 1999}},
		},
		{
			name: "payments",
			call: func(ctx context.Context) (any, error) { return s.Payments(ctx, 1, q) },
			want: []report.Payment{{ID: 201, AmountCents: 4200, Method: "card"}, {ID: 202, AmountCents: 1999, Method: "bank-transfer"}},
		},
		{
			name: "recommendations",
			call: func(ctx context.Context) (any, error) { return s.Recommendations(ctx, 1, q) },
			want: []report.Product{{ID: 301, Name: "Analytical Engine manual"}, {ID: 302, Name: "Punched cards (box of 500)"}},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			start := time.Now()
			got, err := tc.call(t.Context())
			if err != nil {
				t.Fatalf("%s(customer 1) error = %v", tc.name, err)
			}
			if took := time.Since(start); took < q.Delay {
				t.Errorf("%s(delay %v) took %v, want at least the delay", tc.name, q.Delay, took)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("%s(customer 1) = %+v, want %+v", tc.name, got, tc.want)
			}
		})
	}
}

func TestLoadCustomerTakesTheInjectedDelayOnTheServer(t *testing.T) {
	t.Parallel()
	s, _ := openTestStore(t, "canceldemo-test-delay")

	start := time.Now()
	if _, err := s.LoadCustomer(t.Context(), 1, report.Query{Delay: 300 * time.Millisecond}); err != nil {
		t.Fatalf("LoadCustomer() error = %v", err)
	}
	if took := time.Since(start); took < 300*time.Millisecond {
		t.Errorf("LoadCustomer(delay 300ms) took %v, want at least 300ms", took)
	}
}

func TestCancellationStopsTheQueryOnThePostgresServer(t *testing.T) {
	t.Parallel()
	s, hub := openTestStore(t, "canceldemo-test-cancel")
	run := hub.StartRun("run-1")
	ctx, cancel := context.WithCancelCause(timeline.WithRunID(t.Context(), "run-1"))
	errClientGone := errors.New("client went away")
	time.AfterFunc(300*time.Millisecond, func() { cancel(errClientGone) })

	start := time.Now()
	_, err := s.LoadCustomer(ctx, 1, report.Query{Delay: 3 * time.Second})
	returned := time.Since(start)

	if !errors.Is(err, context.Canceled) {
		t.Errorf("LoadCustomer() after cancel: error = %v, want it to wrap context.Canceled", err)
	}
	if returned > time.Second {
		t.Errorf("LoadCustomer() returned %v after start, want promptly after the 300ms cancel", returned)
	}

	// Give the server a moment to act on the cancel request, then look.
	time.Sleep(300 * time.Millisecond)
	active, err := s.Activity(t.Context())
	if err != nil {
		t.Fatalf("Activity() error = %v", err)
	}
	if len(active) > 0 {
		t.Errorf("queries still running on the server after cancel: %+v", active)
	}

	events, _ := run.Since(0)
	if len(events) != 2 || events[1].Kind != timeline.KindCancelled || events[1].Cause != errClientGone.Error() {
		t.Errorf("db events = %+v, want start then cancelled with cause %q", events, errClientGone)
	}

	waitUntilIdle(t, s)
}

func TestActivityDescribesRunningQueries(t *testing.T) {
	t.Parallel()
	s, _ := openTestStore(t, "canceldemo-test-activity")

	done := make(chan struct{})
	go func() {
		defer close(done)
		s.LoadCustomer(t.Context(), 2, report.Query{Delay: time.Second})
	}()
	t.Cleanup(func() { <-done })

	time.Sleep(300 * time.Millisecond)
	active, err := s.Activity(t.Context())
	if err != nil {
		t.Fatalf("Activity() error = %v", err)
	}
	if len(active) != 1 {
		t.Fatalf("Activity() returned %d queries, want 1: %+v", len(active), active)
	}
	q := active[0]
	if !strings.Contains(q.Query, "pg_sleep") || q.PID == 0 || q.Running < 200*time.Millisecond || q.Step != "load-customer" {
		t.Errorf("Activity()[0] = %+v, want the sleeping load-customer query with a PID and a running time of at least 200ms", q)
	}
}

// waitUntilIdle waits for queries this test left running on the server, so they don't outlive the test.
func waitUntilIdle(t *testing.T, s *store.Store) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		active, err := s.Activity(t.Context())
		if err == nil && len(active) == 0 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Errorf("queries still running on the server 5s after the test")
}

func TestInjectedFailureIsRaisedByThePostgresServer(t *testing.T) {
	t.Parallel()
	s, _ := openTestStore(t, "canceldemo-test-fail")
	q := report.Query{Delay: 200 * time.Millisecond, Fail: true}

	tests := []struct {
		step string
		call func(ctx context.Context) error
	}{
		{step: "load-customer", call: func(ctx context.Context) error { _, err := s.LoadCustomer(ctx, 1, q); return err }},
		{step: "orders", call: func(ctx context.Context) error { _, err := s.Orders(ctx, 1, q); return err }},
		{step: "payments", call: func(ctx context.Context) error { _, err := s.Payments(ctx, 1, q); return err }},
		{step: "recommendations", call: func(ctx context.Context) error { _, err := s.Recommendations(ctx, 1, q); return err }},
	}
	for _, tc := range tests {
		t.Run(tc.step, func(t *testing.T) {
			t.Parallel()
			start := time.Now()
			err := tc.call(t.Context())
			if err == nil || !strings.Contains(err.Error(), "injected failure in "+tc.step) || !strings.Contains(err.Error(), "SQLSTATE") {
				t.Errorf("%s with Fail: error = %v, want Postgres's error naming the step", tc.step, err)
			}
			if took := time.Since(start); took < q.Delay {
				t.Errorf("%s with Fail returned after %v, want after the %v delay", tc.step, took, q.Delay)
			}
		})
	}
}

func TestSaveReport(t *testing.T) {
	t.Parallel()
	s, _ := openTestStore(t, "canceldemo-test-save")
	rep := report.Report{
		Customer:        report.Customer{ID: 1, Name: "Ada Lovelace"},
		Orders:          []report.Order{{ID: 101, TotalCents: 4200}, {ID: 102, TotalCents: 1999}},
		Payments:        []report.Payment{{ID: 201, AmountCents: 4200, Method: "card"}},
		Recommendations: []report.Product{{ID: 301, Name: "Analytical Engine manual"}},
	}

	tests := []struct {
		name     string
		q        report.Query
		cancelAt time.Duration
		wantErr  error
		wantRows int
	}{
		// A header plus one line per order, payment and recommendation.
		{name: "commits the header and every line", q: report.Query{Delay: 100 * time.Millisecond}, wantRows: 5},
		{name: "cancel between inserts rolls everything back", q: report.Query{Delay: 3 * time.Second},
			cancelAt: 300 * time.Millisecond, wantErr: context.Canceled, wantRows: 0},
		{name: "failure between inserts rolls everything back", q: report.Query{Delay: 100 * time.Millisecond, Fail: true},
			wantRows: 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			runID := "save-" + rand.Text()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.cancelAt > 0 {
				time.AfterFunc(tc.cancelAt, cancel)
			}

			start := time.Now()
			err := s.SaveReport(ctx, runID, rep, tc.q)
			switch {
			case tc.q.Fail && (err == nil || !strings.Contains(err.Error(), "injected failure in save-report")):
				t.Errorf("SaveReport() with Fail: error = %v, want Postgres's injected failure", err)
			case !tc.q.Fail && !errors.Is(err, tc.wantErr):
				t.Errorf("SaveReport() error = %v, want %v", err, tc.wantErr)
			}
			if tc.cancelAt > 0 && time.Since(start) > time.Second {
				t.Errorf("SaveReport() returned %v after start, want promptly after the cancel", time.Since(start))
			}

			rows, err := s.ReportRows(t.Context(), runID)
			if err != nil {
				t.Fatalf("ReportRows() error = %v", err)
			}
			if rows != tc.wantRows {
				t.Errorf("ReportRows() = %d after SaveReport, want %d", rows, tc.wantRows)
			}
		})
	}
}

func TestWriteAudit(t *testing.T) {
	t.Parallel()
	s, _ := openTestStore(t, "canceldemo-test-audit")

	tests := []struct {
		name     string
		q        report.Query
		cancelAt time.Duration
		wantErr  error
		written  bool
	}{
		{name: "writes the entry", q: report.Query{Delay: 100 * time.Millisecond}, written: true},
		{name: "cancelled before it is written", q: report.Query{Delay: 3 * time.Second},
			cancelAt: 300 * time.Millisecond, wantErr: context.Canceled},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			entry := report.AuditEntry{RunID: "audit-" + rand.Text(), CustomerID: 1,
				Outcome: report.AuditCancelled, Detail: "client went away"}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.cancelAt > 0 {
				time.AfterFunc(tc.cancelAt, cancel)
			}

			if err := s.WriteAudit(ctx, entry, tc.q); !errors.Is(err, tc.wantErr) {
				t.Errorf("WriteAudit() error = %v, want %v", err, tc.wantErr)
			}

			got, err := s.AuditEntries(t.Context(), entry.RunID)
			if err != nil {
				t.Fatalf("AuditEntries() error = %v", err)
			}
			var want []report.AuditEntry
			if tc.written {
				want = []report.AuditEntry{entry}
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("AuditEntries(%s) = %+v, want %+v", entry.RunID, got, want)
			}
		})
	}
}

func TestNonContextAPIIgnoresCancellation(t *testing.T) {
	t.Parallel()
	s, _ := openTestStore(t, "canceldemo-test-no-ctx-api")
	rep := report.Report{Customer: report.Customer{ID: 1}, Orders: []report.Order{{ID: 101}}}
	q := report.Query{Delay: 1500 * time.Millisecond, WithoutContext: true}

	tests := []struct {
		name string
		step string
		call func(ctx context.Context, runID string) error
		rows int // report rows saved, for SaveReport
	}{
		{name: "query", step: "load-customer", call: func(ctx context.Context, _ string) error {
			_, err := s.LoadCustomer(ctx, 1, q)
			return err
		}},
		{name: "transaction", step: "save-report", rows: 2, call: func(ctx context.Context, runID string) error {
			return s.SaveReport(ctx, runID, rep, q)
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Not parallel: each looks for its own query in this store's pg_stat_activity.
			runID := "no-ctx-" + rand.Text()
			ctx, cancel := context.WithCancel(t.Context())
			time.AfterFunc(200*time.Millisecond, cancel)

			stillRunning := make(chan []store.ActiveQuery, 1)
			time.AfterFunc(700*time.Millisecond, func() {
				active, _ := s.Activity(t.Context())
				stillRunning <- active
			})

			start := time.Now()
			if err := tc.call(ctx, runID); err != nil {
				t.Errorf("%s with WithoutContext, cancelled at 200ms: error = %v, want it to finish regardless", tc.name, err)
			}
			if took := time.Since(start); took < q.Delay {
				t.Errorf("%s returned after %v, want it to run its full %v despite the cancel", tc.name, took, q.Delay)
			}
			if active := <-stillRunning; len(active) != 1 || active[0].Step != tc.step {
				t.Errorf("Activity() 500ms after the cancel = %+v, want the %s query still running", active, tc.step)
			}
			if tc.rows > 0 {
				if n, _ := s.ReportRows(t.Context(), runID); n != tc.rows {
					t.Errorf("ReportRows() = %d, want %d: the cancelled save went through", n, tc.rows)
				}
			}
		})
	}
}

func TestNotify(t *testing.T) {
	t.Parallel()
	s, _ := openTestStore(t, "canceldemo-test-notify")

	tests := []struct {
		name     string
		q        report.Query
		cancelAt time.Duration
		wantErr  error
		wantSent int
	}{
		{name: "sends the notification", q: report.Query{Delay: 100 * time.Millisecond}, wantSent: 1},
		{name: "cancelled before it is sent", q: report.Query{Delay: 3 * time.Second},
			cancelAt: 300 * time.Millisecond, wantErr: context.Canceled},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			runID := "notify-" + rand.Text()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.cancelAt > 0 {
				time.AfterFunc(tc.cancelAt, cancel)
			}

			if err := s.Notify(ctx, runID, 1, tc.q); !errors.Is(err, tc.wantErr) {
				t.Errorf("Notify() error = %v, want %v", err, tc.wantErr)
			}
			sent, err := s.Notifications(t.Context(), runID)
			if err != nil {
				t.Fatalf("Notifications() error = %v", err)
			}
			if sent != tc.wantSent {
				t.Errorf("Notifications(%s) = %d, want %d", runID, sent, tc.wantSent)
			}
		})
	}
}

func TestMaxOpenConnsMakesQueriesWaitForAConnection(t *testing.T) {
	t.Parallel()
	url := os.Getenv("CANCELDEMO_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("CANCELDEMO_TEST_DATABASE_URL not set; run `make test-integration`")
	}
	s, err := store.Open(t.Context(), url, store.Options{ApplicationName: "canceldemo-test-pool", MaxOpenConns: 1}, timeline.NewHub(10))
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	t.Cleanup(func() { s.Close() })

	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			if _, err := s.LoadCustomer(t.Context(), 1, report.Query{Delay: 200 * time.Millisecond}); err != nil {
				t.Errorf("LoadCustomer() error = %v", err)
			}
		})
	}
	wg.Wait()

	stats := s.PoolStats()
	if stats.MaxOpenConnections != 1 || stats.WaitCount < 1 || stats.WaitDuration < 100*time.Millisecond {
		t.Errorf("PoolStats() = %+v, want at most 1 connection, and the second query waiting about 200ms for it", stats)
	}
}
