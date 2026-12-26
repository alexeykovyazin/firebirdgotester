package emul

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"testing"
)

// fakeConn counts the open and closed connections; its COMMIT fails when
// failCommit is set.
type fakeDriver struct {
	opened, closed int
	failCommit     bool
}

type fakeConn struct{ d *fakeDriver }

func (d *fakeDriver) Open(string) (driver.Conn, error) { d.opened++; return &fakeConn{d}, nil }

func (c *fakeConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("not used") }
func (c *fakeConn) Close() error                        { c.d.closed++; return nil }
func (c *fakeConn) Begin() (driver.Tx, error)           { return c, nil }
func (c *fakeConn) Rollback() error                     { return nil }
func (c *fakeConn) Commit() error {
	if c.d.failCommit {
		return errors.New("object is in use")
	}
	return nil
}

func TestRunTxClosesConnectionAfterFailedCommit(t *testing.T) {
	d := &fakeDriver{}
	sql.Register("fake-ddltx", d)
	db, err := sql.Open("fake-ddltx", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	nothing := func(*sql.Tx) error { return nil }
	ctx := context.Background()

	if err := RunTx(ctx, db, nil, nothing); err != nil {
		t.Fatalf("good commit: %v", err)
	}
	if d.closed != 0 {
		t.Fatalf("a good commit closed the connection")
	}
	d.failCommit = true
	if err := RunTx(ctx, db, nil, nothing); err == nil {
		t.Fatal("the error of COMMIT is lost")
	}
	if d.closed != 1 {
		t.Fatalf("closed %d connections after a failed COMMIT, want 1", d.closed)
	}
	d.failCommit = false
	if err := RunTx(ctx, db, nil, nothing); err != nil {
		t.Fatalf("the pool does not work after a failed COMMIT: %v", err)
	}
	if d.opened != 2 {
		t.Fatalf("opened %d connections, want 2", d.opened)
	}
}
