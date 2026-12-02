package store

// This file holds the store's deliberately wrong context handling, and nothing else. It is reachable only
// through report.Query.WithoutContext, set by the store-driver propagation knob. The correct path in
// store.go stays the default.

import (
	"context"
	"database/sql"
)

// withoutContext is the mistake the non-context-api scenario shows: calling database/sql's Query, QueryRow
// and Exec instead of their Context versions. The store's code still reads QueryContext(ctx, ...), as it
// would after a refactor that added ctx parameters, but the driver never sees ctx, so nothing can cancel
// the query. The older methods compile, look fine and pass go vet; the noctx and contextcheck linters
// catch them.
type withoutContext struct {
	db interface {
		Query(query string, args ...any) (*sql.Rows, error)
		QueryRow(query string, args ...any) *sql.Row
		Exec(query string, args ...any) (sql.Result, error)
	}
}

func (w withoutContext) QueryContext(_ context.Context, query string, args ...any) (*sql.Rows, error) {
	return w.db.Query(query, args...)
}

func (w withoutContext) QueryRowContext(_ context.Context, query string, args ...any) *sql.Row {
	return w.db.QueryRow(query, args...)
}

func (w withoutContext) ExecContext(_ context.Context, query string, args ...any) (sql.Result, error) {
	return w.db.Exec(query, args...)
}

// beginWithoutContext is the same mistake for a transaction: Begin instead of BeginTx(ctx, ...), so
// cancelling ctx no longer rolls the transaction back.
func beginWithoutContext(db *sql.DB) (*sql.Tx, sqlConn, error) {
	tx, err := db.Begin()
	return tx, withoutContext{tx}, err
}
