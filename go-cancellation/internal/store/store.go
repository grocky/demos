// Package store is the database layer of the demo: Postgres through database/sql and the pgx driver. Every
// query sleeps on the server for the delay the scenario asks for, so cancelling it is real work that
// Postgres must stop, and pg_stat_activity can show whether it did.
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgconn/ctxwatch"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/grocky/demos/go-cancellation/internal/report"
	"github.com/grocky/demos/go-cancellation/internal/scenario"
	"github.com/grocky/demos/go-cancellation/internal/timeline"
)

// ErrNotFound is returned when a requested row does not exist.
var ErrNotFound = errors.New("not found")

// cancelRequestFallback is how long to wait for the server to honour a cancel request before also
// interrupting the socket. It must be above zero: the cancel request is sent under the same deadline.
const cancelRequestFallback = time.Second

// Options configure a Store.
type Options struct {
	// ApplicationName tags this store's connections in pg_stat_activity, and Activity reports only the
	// queries carrying it. Defaults to "canceldemo".
	ApplicationName string
	// MaxOpenConns caps the connection pool. Zero means no cap. With a cap, queries nobody can cancel hold
	// connections that other requests then wait for.
	MaxOpenConns int
}

// Store reads and writes the demo's data.
type Store struct {
	db      *sql.DB
	appName string
	hub     *timeline.Hub
}

// Open connects to Postgres at databaseURL and checks the connection. Events are recorded in hub.
func Open(ctx context.Context, databaseURL string, opts Options, hub *timeline.Hub) (*Store, error) {
	cfg, err := pgx.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parsing database url: %w", err)
	}
	if opts.ApplicationName == "" {
		opts.ApplicationName = "canceldemo"
	}
	cfg.RuntimeParams["application_name"] = opts.ApplicationName

	// On cancel, ask Postgres to cancel the running statement and keep the connection for reuse. pgx's
	// default instead interrupts the socket and throws the connection away (it still sends a cancel request
	// while closing, so the server stops either way); under frequent cancellation that means constant
	// reconnecting.
	cfg.BuildContextWatcherHandler = func(c *pgconn.PgConn) ctxwatch.Handler {
		return &pgconn.CancelRequestContextWatcherHandler{Conn: c, DeadlineDelay: cancelRequestFallback}
	}

	db := stdlib.OpenDB(*cfg)
	db.SetMaxOpenConns(opts.MaxOpenConns)
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("connecting to database: %w", err)
	}
	return &Store{db: db, appName: opts.ApplicationName, hub: hub}, nil
}

// PoolStats returns the state of the connection pool.
func (s *Store) PoolStats() sql.DBStats { return s.db.Stats() }

// Close releases the connection pool.
func (s *Store) Close() error { return s.db.Close() }

// LoadCustomer returns the customer with the given ID after sleeping q.Delay on the server.
func (s *Store) LoadCustomer(ctx context.Context, id int64, q report.Query) (c report.Customer, err error) {
	defer s.observe(ctx, scenario.StepLoadCustomer)(&err)
	if q.Fail {
		return report.Customer{}, s.fail(ctx, s.conn(q), scenario.StepLoadCustomer, q)
	}

	row := s.conn(q).QueryRowContext(ctx,
		tagged(scenario.StepLoadCustomer, `SELECT c.id, c.name FROM pg_sleep($2) CROSS JOIN customers c WHERE c.id = $1`),
		id, q.Delay.Seconds())
	if err := row.Scan(&c.ID, &c.Name); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return report.Customer{}, fmt.Errorf("customer %d: %w", id, ErrNotFound)
		}
		return report.Customer{}, withContextErr(ctx, err)
	}
	return c, nil
}

// Orders returns the customer's orders after sleeping q.Delay on the server.
func (s *Store) Orders(ctx context.Context, customerID int64, q report.Query) (_ []report.Order, err error) {
	defer s.observe(ctx, scenario.StepOrders)(&err)
	if q.Fail {
		return nil, s.fail(ctx, s.conn(q), scenario.StepOrders, q)
	}
	return queryAll(ctx, s.conn(q), scenario.StepOrders,
		`SELECT o.id, o.total_cents FROM pg_sleep($2) CROSS JOIN orders o WHERE o.customer_id = $1 ORDER BY o.id`,
		[]any{customerID, q.Delay.Seconds()},
		func(rows *sql.Rows, o *report.Order) error { return rows.Scan(&o.ID, &o.TotalCents) })
}

// Payments returns the customer's payments after sleeping q.Delay on the server.
func (s *Store) Payments(ctx context.Context, customerID int64, q report.Query) (_ []report.Payment, err error) {
	defer s.observe(ctx, scenario.StepPayments)(&err)
	if q.Fail {
		return nil, s.fail(ctx, s.conn(q), scenario.StepPayments, q)
	}
	return queryAll(ctx, s.conn(q), scenario.StepPayments,
		`SELECT p.id, p.amount_cents, p.method FROM pg_sleep($2) CROSS JOIN payments p WHERE p.customer_id = $1 ORDER BY p.id`,
		[]any{customerID, q.Delay.Seconds()},
		func(rows *sql.Rows, p *report.Payment) error { return rows.Scan(&p.ID, &p.AmountCents, &p.Method) })
}

// Recommendations returns products recommended for the customer after sleeping q.Delay on the server.
func (s *Store) Recommendations(ctx context.Context, customerID int64, q report.Query) (_ []report.Product, err error) {
	defer s.observe(ctx, scenario.StepRecommendations)(&err)
	if q.Fail {
		return nil, s.fail(ctx, s.conn(q), scenario.StepRecommendations, q)
	}
	return queryAll(ctx, s.conn(q), scenario.StepRecommendations,
		`SELECT p.id, p.name FROM pg_sleep($2) CROSS JOIN recommendations r JOIN products p ON p.id = r.product_id
		 WHERE r.customer_id = $1 ORDER BY p.id`,
		[]any{customerID, q.Delay.Seconds()},
		func(rows *sql.Rows, p *report.Product) error { return rows.Scan(&p.ID, &p.Name) })
}

// SaveReport writes r as the report of run runID: a header row, then one line per order, payment and
// recommendation, in a single transaction. The server sleeps q.Delay between the header and the lines, so a
// cancellation (or q.Fail) lands with the report half written; the transaction makes sure none of it is
// kept.
func (s *Store) SaveReport(ctx context.Context, runID string, r report.Report, q report.Query) (err error) {
	defer s.observe(ctx, scenario.StepSaveReport)(&err)

	tx, conn, err := s.begin(ctx, q)
	if err != nil {
		return withContextErr(ctx, err)
	}
	if err := s.writeReport(ctx, conn, runID, r, q); err != nil {
		// After a cancellation database/sql has already rolled back and this returns ErrTxDone.
		_ = tx.Rollback()
		return fmt.Errorf("report transaction rolled back: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("committing report: %w", withContextErr(ctx, err))
	}
	return nil
}

// begin starts the transaction SaveReport writes in.
func (s *Store) begin(ctx context.Context, q report.Query) (*sql.Tx, sqlConn, error) {
	if q.WithoutContext {
		return beginWithoutContext(s.db)
	}
	// BeginTx ties the transaction to ctx: if ctx is cancelled before Commit, database/sql rolls it back
	// on its own, and every later call on tx fails.
	tx, err := s.db.BeginTx(ctx, nil)
	return tx, tx, err
}

func (s *Store) writeReport(ctx context.Context, tx sqlConn, runID string, r report.Report, q report.Query) error {
	var reportID int64
	err := tx.QueryRowContext(ctx, tagged(scenario.StepSaveReport, `INSERT INTO reports (run_id, customer_id) VALUES ($1, $2) RETURNING id`),
		runID, r.Customer.ID).Scan(&reportID)
	if err != nil {
		return withContextErr(ctx, err)
	}
	s.hub.Emit(ctx, timeline.Event{Layer: timeline.LayerDB, Step: string(scenario.StepSaveReport), Kind: timeline.KindInfo,
		Message: "header inserted, not committed yet"})

	if q.Fail {
		return s.fail(ctx, tx, scenario.StepSaveReport, q)
	}
	if _, err := tx.ExecContext(ctx, tagged(scenario.StepSaveReport, `SELECT pg_sleep($1)`), q.Delay.Seconds()); err != nil {
		return withContextErr(ctx, err)
	}

	type line struct {
		section string
		itemID  int64
	}
	var lines []line
	for _, o := range r.Orders {
		lines = append(lines, line{"order", o.ID})
	}
	for _, p := range r.Payments {
		lines = append(lines, line{"payment", p.ID})
	}
	for _, p := range r.Recommendations {
		lines = append(lines, line{"recommendation", p.ID})
	}
	for _, l := range lines {
		if _, err := tx.ExecContext(ctx, tagged(scenario.StepSaveReport, `INSERT INTO report_lines (report_id, section, item_id) VALUES ($1, $2, $3)`),
			reportID, l.section, l.itemID); err != nil {
			return withContextErr(ctx, err)
		}
	}
	return nil
}

// ReportRows counts the rows saved for run runID's report, header and lines together. It is how the demo
// proves a cancelled save left nothing behind.
func (s *Store) ReportRows(ctx context.Context, runID string) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `
		SELECT (SELECT count(*) FROM reports WHERE run_id = $1)
		     + (SELECT count(*) FROM report_lines l JOIN reports r ON r.id = l.report_id WHERE r.run_id = $1)`,
		runID).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("counting report rows: %w", err)
	}
	return n, nil
}

// WriteAudit records how a run ended, after sleeping q.Delay on the server.
func (s *Store) WriteAudit(ctx context.Context, e report.AuditEntry, q report.Query) (err error) {
	defer s.observe(ctx, scenario.StepAudit)(&err)
	_, err = s.conn(q).ExecContext(ctx, tagged(scenario.StepAudit, `
		INSERT INTO audit_log (run_id, customer_id, outcome, detail)
		SELECT $1, $2, $3, $4 FROM pg_sleep($5)`),
		e.RunID, e.CustomerID, string(e.Outcome), e.Detail, q.Delay.Seconds())
	return withContextErr(ctx, err)
}

// Notify records that customerID was told run runID's report is ready, after sleeping q.Delay on the server
// (standing in for a slow mail or push service).
func (s *Store) Notify(ctx context.Context, runID string, customerID int64, q report.Query) (err error) {
	defer s.observe(ctx, scenario.StepNotify)(&err)
	_, err = s.conn(q).ExecContext(ctx, tagged(scenario.StepNotify, `
		INSERT INTO notifications (run_id, customer_id) SELECT $1, $2 FROM pg_sleep($3)`),
		runID, customerID, q.Delay.Seconds())
	return withContextErr(ctx, err)
}

// Notifications counts the notifications sent for run runID.
func (s *Store) Notifications(ctx context.Context, runID string) (int, error) {
	var n int
	if err := s.db.QueryRowContext(ctx, `SELECT count(*) FROM notifications WHERE run_id = $1`, runID).Scan(&n); err != nil {
		return 0, fmt.Errorf("counting notifications: %w", err)
	}
	return n, nil
}

// AuditEntries returns the audit entries for run runID, oldest first.
func (s *Store) AuditEntries(ctx context.Context, runID string) ([]report.AuditEntry, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT run_id, customer_id, outcome, detail FROM audit_log WHERE run_id = $1 ORDER BY id`, runID)
	if err != nil {
		return nil, fmt.Errorf("reading audit log: %w", err)
	}
	defer rows.Close()
	var out []report.AuditEntry
	for rows.Next() {
		var e report.AuditEntry
		if err := rows.Scan(&e.RunID, &e.CustomerID, &e.Outcome, &e.Detail); err != nil {
			return nil, fmt.Errorf("reading audit log: %w", err)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// sqlConn is how the store calls database/sql: the pool or a transaction, both of which take ctx on every
// call. The non-context-api scenario swaps in a version that does not (see unpropagated.go).
type sqlConn interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// conn returns how to call database/sql for q.
func (s *Store) conn(q report.Query) sqlConn {
	if q.WithoutContext {
		return withoutContext{s.db}
	}
	return s.db
}

// tagged labels a statement with the step that runs it. The label shows in pg_stat_activity, so Activity
// can say which step a running query belongs to.
func tagged(step scenario.Step, query string) string {
	return stepTagPrefix + string(step) + stepTagSuffix + query
}

const (
	stepTagPrefix = "/* canceldemo:"
	stepTagSuffix = " */ "
)

// fail sleeps q.Delay on the server and then has the server raise an error naming the step.
func (s *Store) fail(ctx context.Context, db sqlConn, step scenario.Step, q report.Query) error {
	_, err := db.ExecContext(ctx, tagged(step, `SELECT canceldemo_fail($2) FROM pg_sleep($1)`),
		q.Delay.Seconds(), "injected failure in "+string(step))
	if err == nil {
		return fmt.Errorf("%s: injected failure was not raised", step)
	}
	return withContextErr(ctx, err)
}

// queryAll runs a query and scans every row into a T.
func queryAll[T any](ctx context.Context, db sqlConn, step scenario.Step, query string, args []any, scan func(*sql.Rows, *T) error) ([]T, error) {
	rows, err := db.QueryContext(ctx, tagged(step, query), args...)
	if err != nil {
		return nil, withContextErr(ctx, err)
	}
	defer rows.Close()
	var out []T
	for rows.Next() {
		var v T
		if err := scan(rows, &v); err != nil {
			return nil, withContextErr(ctx, err)
		}
		out = append(out, v)
	}
	if err := rows.Err(); err != nil {
		return nil, withContextErr(ctx, err)
	}
	return out, nil
}

// ActiveQuery is a statement currently running on the server for this store's application name.
type ActiveQuery struct {
	PID int `json:"pid"`
	// Step is the step the query belongs to, from its tag; empty for an untagged query.
	Step    string        `json:"step,omitempty"`
	Query   string        `json:"query"`
	Running time.Duration `json:"running"`
}

// Activity lists the statements this store's connections are running on the server right now, according
// to pg_stat_activity. It is how the demo proves whether a cancelled query actually stopped.
func (s *Store) Activity(ctx context.Context) ([]ActiveQuery, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT pid, query, EXTRACT(EPOCH FROM clock_timestamp() - query_start)
		FROM pg_stat_activity
		WHERE application_name = $1 AND state = 'active' AND pid <> pg_backend_pid()
		ORDER BY query_start`, s.appName)
	if err != nil {
		return nil, fmt.Errorf("reading pg_stat_activity: %w", err)
	}
	defer rows.Close()

	var out []ActiveQuery
	for rows.Next() {
		var q ActiveQuery
		var seconds float64
		if err := rows.Scan(&q.PID, &q.Query, &seconds); err != nil {
			return nil, fmt.Errorf("reading pg_stat_activity: %w", err)
		}
		q.Running = time.Duration(seconds * float64(time.Second))
		if rest, ok := strings.CutPrefix(q.Query, stepTagPrefix); ok {
			q.Step, _, _ = strings.Cut(rest, stepTagSuffix)
		}
		out = append(out, q)
	}
	return out, rows.Err()
}

// observe records the start of a step and returns a function that records its outcome.
func (s *Store) observe(ctx context.Context, step scenario.Step) func(*error) {
	s.hub.Emit(ctx, timeline.Event{Layer: timeline.LayerDB, Step: string(step), Kind: timeline.KindStart})
	return func(err *error) { s.hub.EmitOutcome(ctx, timeline.LayerDB, string(step), *err) }
}

// withContextErr makes sure an error caused by cancellation wraps the context's error. With a cancel
// request, Postgres answers with its own "canceling statement" error, which callers could not otherwise
// tell apart from a genuine failure.
func withContextErr(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil && !errors.Is(err, ctxErr) {
		return fmt.Errorf("%w: %w", ctxErr, err)
	}
	return err
}
