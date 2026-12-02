// Package store is the database layer of the demo: Postgres through database/sql and the pgx driver. Every
// query sleeps on the server for the delay the scenario asks for, so cancelling it is real work that
// Postgres must stop, and pg_stat_activity can show whether it did.
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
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
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("connecting to database: %w", err)
	}
	return &Store{db: db, appName: opts.ApplicationName, hub: hub}, nil
}

// Close releases the connection pool.
func (s *Store) Close() error { return s.db.Close() }

// LoadCustomer returns the customer with the given ID after sleeping q.Delay on the server.
func (s *Store) LoadCustomer(ctx context.Context, id int64, q report.Query) (c report.Customer, err error) {
	defer s.observe(ctx, scenario.StepLoadCustomer)(&err)

	row := s.db.QueryRowContext(ctx,
		`SELECT c.id, c.name FROM pg_sleep($2) CROSS JOIN customers c WHERE c.id = $1`,
		id, q.Delay.Seconds())
	if err := row.Scan(&c.ID, &c.Name); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return report.Customer{}, fmt.Errorf("customer %d: %w", id, ErrNotFound)
		}
		return report.Customer{}, withContextErr(ctx, err)
	}
	return c, nil
}

// ActiveQuery is a statement currently running on the server for this store's application name.
type ActiveQuery struct {
	PID     int           `json:"pid"`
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
