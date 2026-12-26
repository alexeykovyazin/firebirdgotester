package emul

import (
	"context"
	"database/sql"
	"database/sql/driver"
)

// DropConn closes the network connection of conn instead of returning it to
// the pool. It is needed after a failed COMMIT, which is normal for DDL under
// load ("object is in use"): database/sql and the driver forget the
// transaction, but the server keeps it active with all its locks. A connection
// that goes back to the pool holds these locks for the rest of the run, and
// every later ALTER of the same table gets a lock conflict.
func DropConn(conn *sql.Conn) {
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
}

// RunTx runs fn in one transaction on a connection of its own and commits it.
// No transaction stays open on the server when fn or the COMMIT fails.
func RunTx(ctx context.Context, db *sql.DB, opts *sql.TxOptions, fn func(tx *sql.Tx) error) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	tx, err := conn.BeginTx(ctx, opts)
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := tx.Commit(); err != nil {
		DropConn(conn)
		return err
	}
	return nil
}
