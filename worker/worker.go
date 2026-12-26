package worker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"fb-loadgen/config"
	"fb-loadgen/emul"
	"fb-loadgen/errlog"
	"fb-loadgen/ops"
	"fb-loadgen/opslog"
	"fb-loadgen/profile"
)

// DebugEnabled controls debug output. The constructor writes it while worker
// goroutines from previous constructions may still read it, so it is atomic.
var DebugEnabled atomic.Bool

// defaultStopTimeout bounds how long Stop waits for the worker goroutine.
const defaultStopTimeout = 5 * time.Second

// ErrNoConnection reports a worker with no usable database handle, either
// because the connection was never opened or because Stop closed it. The run
// loop treats it as fatal: the worker exits and the ramp scheduler is free to
// start a replacement.
var ErrNoConnection = errors.New("worker has no usable database connection")

// OpTimeoutError marks a failure caused by the per-operation tx-timeout
// deadline (--tx-timeout) while the worker context is still live. The run
// loop treats it as a measured, transient event and keeps the worker running:
// the load profiles deliberately create lock contention, and exiting here
// would silently shrink the load, because the ramp scheduler never respawns
// exited workers (V17).
type OpTimeoutError struct{ Err error }

func (e *OpTimeoutError) Error() string { return "operation timed out: " + e.Err.Error() }
func (e *OpTimeoutError) Unwrap() error { return e.Err }

// opDeadlineExceeded reports that the operation-scoped deadline fired while
// the worker context is still alive. If the worker context is done, the
// failure is shutdown, not a timeout.
func (w *Worker) opDeadlineExceeded(opCtx context.Context) bool {
	return w.ctx.Err() == nil && errors.Is(opCtx.Err(), context.DeadlineExceeded)
}

// Connector opens and closes the per-worker database handle.
// *db.ConnectionFactory satisfies it; tests substitute a stub.
type Connector interface {
	Open() (*sql.DB, error)
	Close(db *sql.DB) error
}

// Worker represents a single worker goroutine that executes database operations
type Worker struct {
	draining      atomic.Bool // Stop() was called, exit after the current operation
	id            int
	ctx           context.Context
	cancel        context.CancelFunc
	connFactory   Connector
	cache         *ops.Cache
	profile       profile.Profile
	config        *config.Config
	metrics       *MetricsCollector
	pauseGate     *PauseGate
	thinkDuration time.Duration
	txTimeout     time.Duration
	stopTimeout   time.Duration

	// mu guards the fields below. Stop runs on the caller's goroutine while
	// run/cleanup run on the worker goroutine, and both touch dbConn.
	mu      sync.Mutex
	dbConn  *sql.DB
	closed  bool
	running bool

	// Extended load mix: per-worker scenario picker and the planned-drop flag.
	// A limbo/conn-drop completion kills the socket on purpose; the next dead-
	// conn error must rebuild the pool in place instead of exiting the worker
	// (ramp never reaps exited workers — V17).
	picker      *ops.Picker
	plannedDrop bool
	kind        ops.OpKind

	// done is closed when the run goroutine exits; the ramp scheduler uses
	// it to reap self-exited workers.
	done chan struct{}

	wg sync.WaitGroup
}

// NewWorker creates a new worker instance
func NewWorker(id int, ctx context.Context, connFactory Connector, cache *ops.Cache, profile profile.Profile, config *config.Config, metrics *MetricsCollector) *Worker {
	return NewWorkerWithPause(id, ctx, connFactory, cache, profile, config, metrics, nil)
}

// NewWorkerWithPause creates a worker that honors an optional pause gate.
func NewWorkerWithPause(id int, ctx context.Context, connFactory Connector, cache *ops.Cache, profile profile.Profile, config *config.Config, metrics *MetricsCollector, pause *PauseGate) *Worker {
	workerCtx, cancel := context.WithCancel(ctx)

	DebugEnabled.Store(config.Debug)

	w := &Worker{
		id:            id,
		ctx:           workerCtx,
		cancel:        cancel,
		connFactory:   connFactory,
		cache:         cache,
		profile:       profile,
		config:        config,
		metrics:       metrics,
		pauseGate:     pause,
		thinkDuration: config.GetThinkDuration(),
		txTimeout:     config.GetTxTimeout(),
		stopTimeout:   defaultStopTimeout,
		running:       false,
		kind:          opKindFor(config),
		done:          make(chan struct{}),
	}
	if config != nil && config.ExtendedLoad.Enabled && config.ExtendedLoad.TxVariants.Mode != "off" {
		w.picker = ops.NewPicker(config.ExtendedLoad, id, time.Now().UnixNano()+int64(id))
	}
	return w
}

// opKindFor decides the access-mode constraint: oltp-emul units are
// execute-procedure calls (write-only); the read-heavy profile consists of
// SELECT operations (read-only variants allowed); everything else draws
// write transactions.
func opKindFor(cfg *config.Config) ops.OpKind {
	if cfg == nil {
		return ops.KindWrite
	}
	switch cfg.Profile {
	case "oltp-emul":
		return ops.KindWrite
	case "read-heavy":
		return ops.KindRead
	default:
		return ops.KindWrite
	}
}

// SetStopTimeout overrides how long Stop waits for the worker goroutine to
// exit before reporting a timeout. Values <= 0 restore the default.
func (w *Worker) SetStopTimeout(d time.Duration) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if d <= 0 {
		d = defaultStopTimeout
	}
	w.stopTimeout = d
}

// conn returns the current database handle, or nil once Stop has closed it.
// Callers must treat nil as fatal rather than dereferencing it.
func (w *Worker) conn() *sql.DB {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	return w.dbConn
}

// OpenConnections reports the size of this worker's pool right now
// (db.Stats().OpenConnections). The scheduler's worker count is bookkeeping:
// a worker parked in a long server-side lock wait is still counted there but
// its pool is one of the live sockets this number (summed over workers)
// actually shows. 0 for a closed or not-yet-started worker.
func (w *Worker) OpenConnections() int {
	db := w.conn()
	if db == nil {
		return 0
	}
	return db.Stats().OpenConnections
}

// Start opens the database connection and, only if that succeeds, starts the
// worker goroutine. A worker that cannot connect is marked dead so it never
// enters the operation loop without a handle.
func (w *Worker) Start() error {
	w.mu.Lock()
	switch {
	case w.running:
		w.mu.Unlock()
		return fmt.Errorf("worker %d is already running", w.id)
	case w.closed:
		w.mu.Unlock()
		return fmt.Errorf("worker %d has already been stopped", w.id)
	}
	w.mu.Unlock()

	dbConn, err := w.connFactory.Open()
	if err == nil && dbConn == nil {
		err = ErrNoConnection
	}
	if err != nil {
		w.metrics.LogSQLError(w.id, "Open", "connect", err)
		// Retire this worker: cancel its derived context so it is not left
		// registered on the parent, and make sure Start cannot be retried
		// into a half-initialized state. The ramp scheduler retries with a
		// fresh worker instead.
		w.cancel()
		w.mu.Lock()
		w.closed = true
		w.mu.Unlock()
		return fmt.Errorf("worker %d failed to open database connection: %w", w.id, err)
	}

	w.mu.Lock()
	w.dbConn = dbConn
	w.running = true
	w.mu.Unlock()

	w.wg.Add(1)
	go w.run()
	return nil
}

// Stop stops the worker and closes the database connection.
// In-flight Firebird calls may ignore context cancel, so the connection is
// closed asynchronously and Wait is bounded to avoid hanging Ctrl-C / Stop.
//
// The handle is closed but never set to nil while the goroutine may still be
// running: a closed *sql.DB returns an error from every call, whereas a nil
// one panics. On timeout the goroutine is left to unwind on its own — its
// context is cancelled and its handle closed, so its next loop iteration exits.
func (w *Worker) Stop() error {
	w.mu.Lock()
	if !w.running {
		w.mu.Unlock()
		return nil
	}
	w.running = false
	timeout := w.stopTimeout
	if timeout <= 0 {
		timeout = defaultStopTimeout
	}
	w.mu.Unlock()

	// Let the current operation end first. A cancelled operation can leave its connection
	// waiting for an answer, with an open transaction and row locks, until the 60 s timeouts of the others.
	w.draining.Store(true)
	select {
	case <-w.done:
	case <-w.ctx.Done():
	case <-time.After(2 * timeout):
	}

	w.mu.Lock()
	w.closed = true
	conn := w.dbConn
	w.mu.Unlock()

	w.cancel()

	if conn != nil {
		go func() { _ = w.connFactory.Close(conn) }()
	}

	done := make(chan struct{})
	go func() {
		w.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-time.After(timeout):
		return fmt.Errorf("worker %d stop timed out", w.id)
	}
}

// run is the main worker loop
func (w *Worker) run() {
	defer w.wg.Done()
	defer close(w.done)
	defer w.cleanup()
	// Last-resort guard. A load generator drives many databases from one
	// process, alongside the web UI session, so a single worker must fail on
	// its own rather than take all of them down. The panic is recorded, this
	// worker exits, and the ramp scheduler starts a replacement.
	defer func() {
		if r := recover(); r != nil {
			err := fmt.Errorf("worker %d panic: %v", w.id, r)
			fmt.Printf("[Worker-%d] recovered from panic: %v\n%s\n", w.id, r, debug.Stack())
			w.metrics.LogSQLError(w.id, "run", "panic", err)
			w.metrics.RecordError(err)
		}
	}()

	for {
		select {
		case <-w.ctx.Done():
			return
		default:
			if w.draining.Load() || !w.pauseGate.WaitIfPaused(w.ctx.Done()) {
				return
			}

			if err := w.executeOperation(); err != nil {
				var opTO *OpTimeoutError
				if errors.As(err, &opTO) {
					// Per-op tx-timeout: already recorded by
					// executeOperation. Transient by design — keep the
					// worker in the loop so the load does not silently
					// decay (ramp never respawns exited workers — V17).
					err = nil
				} else if isCancelErr(err) || w.ctx.Err() != nil {
					return
				} else {
					// No usable handle: Stop closed it, the pool is gone, or a
					// limbo/conn-drop completion just killed the socket. Rebuild
					// the pool in place for planned drops AND unplanned stale
					// connections alike (server-side sweep, TCP reset): the ramp
					// scheduler never respawns exited workers (V17), so an exit
					// permanently shrinks the load — on FB4 the pool decayed to a
					// quarter over ten minutes. Exit only when the database is
					// really unreachable (rebuild fails).
					if isDeadConnErr(err) {
						_ = w.takePlannedDrop()
						if rerr := w.rebuildConn(); rerr == nil {
							err = nil
						} else {
							return
						}
					} else {
						w.metrics.RecordError(err)
						// A server that is down must not turn the worker into a
						// busy loop that floods the error log.
						if strings.Contains(err.Error(), "failed to begin transaction") {
							select {
							case <-time.After(200 * time.Millisecond):
							case <-w.ctx.Done():
								return
							}
						}
					}
				}
			}

			if w.thinkDuration > 0 {
				select {
				case <-time.After(w.thinkDuration):
				case <-w.ctx.Done():
					return
				}
			}
		}
	}
}

// executeOperation executes a single database operation
func (w *Worker) executeOperation() error {
	startTime := time.Now()

	if DebugEnabled.Load() {
		fmt.Printf("[Worker-%d] Starting operation...\n", w.id)
	}

	// Take the handle once, under the lock. Stop can close it concurrently;
	// a closed handle returns an error, but dereferencing a nil one panics.
	conn := w.conn()
	if conn == nil {
		return fmt.Errorf("worker %d: %w", w.id, ErrNoConnection)
	}

	// Get next operation from profile BEFORE the transaction begins (T2):
	// selection is pure, and the scenario depends on the operation kind.
	op, opName := w.profile.NextOpWithName()
	if op == nil {
		err := fmt.Errorf("worker %d got nil operation from profile", w.id)
		w.metrics.LogSQLError(w.id, "NextOp", "command", err)
		return err
	}

	// Draw the transaction scenario (extended load mix). enabled=false
	// reproduces the historical behavior: fixed TxOptions for oltp-emul,
	// driver default otherwise.
	var txOpts *sql.TxOptions
	var sc ops.Scenario
	scenarioActive := false
	if w.picker != nil {
		if drawn, ok := w.picker.Pick(w.kind); ok {
			sc = drawn
			txOpts = &sql.TxOptions{Isolation: sql.IsolationLevel(sc.Level), ReadOnly: sc.ReadOnly}
			scenarioActive = true
		}
	}
	if txOpts == nil && w.config != nil && w.config.Profile == "oltp-emul" {
		// oltp-emul units require NOWAIT transactions (SP_CHECK_NOWAIT_OR_TIMEOUT
		// rejects WAIT); other profiles keep the driver default.
		txOpts = emul.TxOptions()
	}

	opsTxn := int64(0)
	if l := w.metrics.OpsLog(); l != nil && scenarioActive {
		opsTxn = l.NextTx()
		l.TxStart(opsTxn, fmt.Sprintf("worker-%d", w.id), sc.Params())
	}

	// Begin transaction with timeout
	ctx, cancel := context.WithTimeout(w.ctx, w.txTimeout)
	defer cancel()

	tx, err := conn.BeginTx(ctx, txOpts)
	if err != nil {
		if w.opDeadlineExceeded(ctx) {
			// tx-timeout hit while waiting for the transaction to start:
			// record the failed transaction, keep the worker alive.
			w.metrics.RecordTransactionNamed(false, time.Since(startTime), opName)
			if scenarioActive {
				w.metrics.RecordVariant(sc, false)
				w.picker.NoteResult(sc, false, opsTxn)
			}
			w.metrics.LogSQLError(w.id, "BeginTx", "timeout", err)
			return &OpTimeoutError{Err: err}
		}
		if isCancelErr(err) || w.ctx.Err() != nil || isDeadConnErr(err) {
			return err
		}
		if DebugEnabled.Load() {
			fmt.Printf("[Worker-%d] FAILED to begin transaction: %v\n", w.id, err)
		}
		w.metrics.LogSQLError(w.id, "BeginTx", "begin", err)
		return fmt.Errorf("worker %d failed to begin transaction: %w", w.id, err)
	}
	// The completion methods below own the transaction end; the fallback
	// rollback only fires on the early-error paths.
	completed := false
	defer func() {
		if !completed {
			_ = tx.Rollback()
		}
	}()

	if DebugEnabled.Load() {
		fmt.Printf("[Worker-%d] Executing operation %s...\n", w.id, opName)
	}
	if l := w.metrics.OpsLog(); l != nil && scenarioActive {
		l.Stmt(opsTxn, opName, 0, 0, false)
	}

	// T5 axes (extended load only): a savepoint wrapped around the unit and
	// an autonomous-SP call inside the live transaction. Both draw per unit
	// execution and only for writable transactions — read-only scenarios
	// cannot run the SP's insert, and savepoints have nothing to track there.
	// The autonomous insert is independent of the outer transaction and the
	// savepoint: its row survives even a final ROLLBACK, which is the point.
	savepointRoll := -1.0
	if w.config != nil && w.config.ExtendedLoad.Enabled && scenarioActive && !sc.ReadOnly {
		tv := w.config.ExtendedLoad.TxVariants
		if tv.SavepointProb > 0 && rand.Float64() < tv.SavepointProb {
			if _, err := tx.ExecContext(ctx, "SAVEPOINT EL_SP"); err != nil {
				return w.t5StatementFailed(ctx, opName, startTime, "SAVEPOINT", err)
			}
			if l := w.metrics.OpsLog(); l != nil {
				l.Stmt(opsTxn, "SAVEPOINT EL_SP", 0, 0, false)
			}
			savepointRoll = rand.Float64()
		}
		if tv.AutonomousCallProb > 0 && rand.Float64() < tv.AutonomousCallProb {
			if _, err := tx.ExecContext(ctx,
				"EXECUTE PROCEDURE SP_ELT_AUTON_LOG (?)", fmt.Sprintf("w%d %s", w.id, opName)); err != nil {
				return w.t5StatementFailed(ctx, opName, startTime, "SP_ELT_AUTON_LOG", err)
			}
			if l := w.metrics.OpsLog(); l != nil {
				l.Stmt(opsTxn, "SP_ELT_AUTON_LOG", 0, 0, false)
			}
		}
	}

	// Execute the operation
	if err := op(ctx, tx, w.cache); err != nil {
		if w.opDeadlineExceeded(ctx) {
			// tx-timeout during the operation: record the failed transaction
			// and keep the worker alive (was previously invisible in metrics
			// and permanently killed the worker).
			dur := time.Since(startTime)
			if w.config != nil && w.config.Profile == "oltp-emul" {
				w.metrics.RecordUnit(opName, dur, emul.OutcomeFailure)
			}
			w.metrics.RecordTransactionNamed(false, dur, opName)
			if scenarioActive {
				w.metrics.RecordVariant(sc, false)
				w.picker.NoteResult(sc, false, opsTxn)
				if l := w.metrics.OpsLog(); l != nil {
					l.Rollback(opsTxn, "timeout", 0, 0, 0, dur, true)
				}
			}
			w.metrics.LogSQLError(w.id, opName, "timeout", err)
			return &OpTimeoutError{Err: err}
		}
		if isCancelErr(err) || w.ctx.Err() != nil {
			return err
		}
		// oltp-emul: route the outcome into per-unit aggregation. The op
		// closure always wraps failures in emul.UnitError with the outcome.
		if w.config != nil && w.config.Profile == "oltp-emul" {
			dur := time.Since(startTime)
			var uo interface{ UnitOutcome() emul.Outcome }
			if errors.As(err, &uo) {
				w.metrics.RecordUnit(opName, dur, uo.UnitOutcome())
			} else {
				w.metrics.RecordUnit(opName, dur, emul.OutcomeFailure)
			}
		}
		isExpected, classifiedErr := ops.ClassifyError(err)
		w.metrics.RecordTransactionNamed(false, time.Since(startTime), opName)
		if scenarioActive {
			w.metrics.RecordVariant(sc, false)
			w.picker.NoteResult(sc, false, opsTxn)
			if l := w.metrics.OpsLog(); l != nil {
				l.Rollback(opsTxn, "stmt_failed", 0, 0, 0, time.Since(startTime), true)
			}
		}
		kind := "unexpected"
		if isExpected {
			kind = "expected"
		}
		w.metrics.LogSQLError(w.id, opName, kind, classifiedErr)
		if isExpected {
			if DebugEnabled.Load() {
				fmt.Printf("[Worker-%d] Operation %s FAILED (expected): %v\n", w.id, opName, classifiedErr)
			}
			return classifiedErr
		}
		if DebugEnabled.Load() {
			fmt.Printf("[Worker-%d] Operation %s FAILED (unexpected): %v\n", w.id, opName, err)
		}
		return fmt.Errorf("worker %d unexpected error: %w", w.id, classifiedErr)
	}

	// Resolve the T5 savepoint drawn before the unit: half the draws undo the
	// unit's writes (ROLLBACK TO — the transaction continues without them and
	// still reaches the completion axis), the rest release the savepoint.
	if savepointRoll >= 0 {
		stmt := "RELEASE SAVEPOINT EL_SP"
		if savepointRoll < 0.5 {
			stmt = "ROLLBACK TO SAVEPOINT EL_SP"
		}
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return w.t5StatementFailed(ctx, opName, startTime, stmt, err)
		}
		if l := w.metrics.OpsLog(); l != nil {
			l.Stmt(opsTxn, stmt, 0, 0, false)
		}
	}

	// Completion axis (T4): commit / rollback / retaining / 2PC / limbo / drop.
	completed = true
	txErr := w.completeTransaction(ctx, tx, sc, scenarioActive, opsTxn)
	if txErr != nil {
		if w.opDeadlineExceeded(ctx) {
			// tx-timeout during completion: the server-side transaction may
			// still resolve; roll back best-effort so the connection is not
			// left holding a live transaction, record the failure and keep
			// the worker alive.
			_ = tx.Rollback()
			dur := time.Since(startTime)
			w.metrics.RecordTransactionNamed(false, dur, opName)
			w.metrics.RecordCompletion(sc.Completion, false)
			if scenarioActive {
				w.metrics.RecordVariant(sc, false)
				w.picker.NoteResult(sc, false, opsTxn)
			}
			w.metrics.LogSQLError(w.id, opName, "commit_timeout", txErr)
			return &OpTimeoutError{Err: txErr}
		}
		if isCancelErr(txErr) || w.ctx.Err() != nil {
			return txErr
		}
		// Planned limbo / hard-drop completions fail on purpose (the socket
		// is dead afterwards); they are not operation failures.
		if scenarioActive && isPlannedDropErr(txErr) {
			w.metrics.RecordTransactionNamed(true, time.Since(startTime), opName)
			w.metrics.RecordVariant(sc, true)
			w.metrics.RecordCompletion(sc.Completion, true)
			if w.config != nil && w.config.Profile == "oltp-emul" {
				w.metrics.RecordUnit(opName, time.Since(startTime), emul.OutcomeOK)
			}
			w.picker.NoteResult(sc, false, opsTxn)
			return nil
		}
		w.metrics.RecordTransactionNamed(false, time.Since(startTime), opName)
		w.metrics.RecordCompletion(sc.Completion, false)
		if scenarioActive {
			w.metrics.RecordVariant(sc, false)
			w.picker.NoteResult(sc, false, opsTxn)
		}
		w.metrics.LogSQLError(w.id, opName, "commit", txErr)
		if DebugEnabled.Load() {
			fmt.Printf("[Worker-%d] Operation %s FAILED to complete (%s): %v\n", w.id, opName, sc.Completion, txErr)
		}
		return fmt.Errorf("worker %d failed to complete transaction: %w", w.id, txErr)
	}

	// Record successful transaction
	w.metrics.RecordTransactionNamed(true, time.Since(startTime), opName)
	if scenarioActive {
		w.metrics.RecordVariant(sc, true)
		w.metrics.RecordCompletion(sc.Completion, true)
		retained := sc.Completion == ops.CompletionCommitRetaining || sc.Completion == ops.CompletionRollbackRetaining
		w.picker.NoteResult(sc, retained, opsTxn)
	}
	if w.config != nil && w.config.Profile == "oltp-emul" {
		// Score pipeline untouched (T6): a unit whose statements ran without
		// error counts OK regardless of the completion variant — the
		// completion axis is part of the load character, not a failure.
		w.metrics.RecordUnit(opName, time.Since(startTime), emul.OutcomeOK)
	}
	if DebugEnabled.Load() {
		fmt.Printf("[Worker-%d] Operation %s SUCCESS (%.2fms)\n", w.id, opName, float64(time.Since(startTime).Microseconds())/1000.0)
	}
	return nil
}

// t5StatementFailed finishes the unit when a T5 statement (savepoint or
// autonomous SP) fails inside the live transaction: it records the unit as
// failed for oltp-emul, logs the failure and returns a wrapped error. The
// deferred rollback in executeOperation tears the transaction down. A per-op
// tx-timeout is returned as OpTimeoutError so the run loop keeps the worker.
func (w *Worker) t5StatementFailed(opCtx context.Context, opName string, startTime time.Time, stmt string, err error) error {
	if w.config != nil && w.config.Profile == "oltp-emul" {
		w.metrics.RecordUnit(opName, time.Since(startTime), emul.OutcomeFailure)
	}
	w.metrics.RecordTransactionNamed(false, time.Since(startTime), opName)
	w.metrics.LogSQLError(w.id, stmt, "unexpected", err)
	if w.opDeadlineExceeded(opCtx) {
		return &OpTimeoutError{Err: err}
	}
	return fmt.Errorf("worker %d %s: %w", w.id, stmt, err)
}

// completeTransaction ends the transaction according to the scenario. For
// twoPhase it enlists the aux database first (engine-side 2PC); limbo and
// connDrop dispatch through the fork's begin-time intents.
func (w *Worker) completeTransaction(ctx context.Context, tx *sql.Tx, sc ops.Scenario, scenarioActive bool, opsTxn int64) error {
	switch sc.Completion {
	case ops.CompletionRollback:
		if scenarioActive {
			if l := w.metrics.OpsLog(); l != nil {
				l.Rollback(opsTxn, "", 0, 0, 0, 0, false)
			}
		}
		return tx.Rollback()
	case ops.CompletionConnDrop:
		// 8000+iso intent: the driver closes the socket without rollback and
		// returns ErrBadConn; this worker rebuilds its pool in place (V17).
		err := tx.Rollback()
		if isPlannedDropErr(err) {
			if l := w.metrics.OpsLog(); l != nil {
				l.Dropped(opsTxn)
			}
			w.setPlannedDrop()
		}
		return err
	case ops.CompletionLimbo:
		// 7000+iso intent: Commit dispatches op_prepare then drops the socket;
		// the transaction stays in limbo until the recovery sidecar resolves it.
		err := tx.Commit()
		if isPlannedDropErr(err) {
			if l := w.metrics.OpsLog(); l != nil {
				l.Prepare(opsTxn, 0, false)
			}
			w.setPlannedDrop()
		}
		return err
	case ops.CompletionTwoPhase:
		// Enlist the aux DB inside this transaction; the commit then runs as
		// an engine-side two-phase commit (F6a).
		if aux := w.config.ExtendedLoad.TxVariants.TwoPhaseAuxDB; aux != "" {
			if err := ops.EnlistTwoPhase(ctx, tx, aux, w.config.User, w.config.Pass, w.id); err != nil {
				// The transaction never reached a completion statement, and
				// the caller already marked it completed — without this
				// rollback the *sql.Tx (and, at MaxOpenConns(1), the whole
				// connection) would be abandoned while the server keeps its
				// locks until the next BeginTx times out.
				_ = tx.Rollback()
				return fmt.Errorf("2pc enlist: %w", err)
			}
		}
		err := tx.Commit()
		if err == nil {
			if l := w.metrics.OpsLog(); l != nil {
				l.Prepare(opsTxn, 0, false)
				l.Commit(opsTxn, 0, 0, 0, 0, false)
			}
		}
		return err
	default: // commit, commitRetaining, rollbackRetaining
		err := tx.Commit()
		if err != nil {
			return err
		}
		if scenarioActive {
			if l := w.metrics.OpsLog(); l != nil {
				switch sc.Completion {
				case ops.CompletionCommitRetaining:
					l.CommitRetaining(opsTxn, 0, 0, 0, 0, false)
				default:
					l.Commit(opsTxn, 0, 0, 0, 0, false)
				}
			}
		}
		return nil
	}
}

// setPlannedDrop marks the connection as deliberately killed: the next
// dead-conn error triggers an in-place pool rebuild instead of worker exit.
func (w *Worker) setPlannedDrop() {
	w.mu.Lock()
	w.plannedDrop = true
	w.mu.Unlock()
}

// takePlannedDrop atomically consumes the planned-drop flag.
func (w *Worker) takePlannedDrop() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	pd := w.plannedDrop
	w.plannedDrop = false
	return pd
}

// Pool-rebuild counters, package-level: workers come and go dynamically and
// the final summary reads run totals, not per-worker values.
var (
	rebuildsOK     atomic.Int64
	rebuildsFailed atomic.Int64
)

// RebuildCounts returns the in-place pool rebuild totals (success, failed).
func RebuildCounts() (ok, failed int64) {
	return rebuildsOK.Load(), rebuildsFailed.Load()
}

// rebuildConn replaces a dead pool in place via the stored connFactory.
// Exit+respawn is not an option: the ramp scheduler never reaps exited
// workers, so the load would silently shrink (V17).
func (w *Worker) rebuildConn() error {
	w.mu.Lock()
	old := w.dbConn
	w.mu.Unlock()

	fresh, err := w.connFactory.Open()
	if err != nil || fresh == nil {
		rebuildsFailed.Add(1)
		return fmt.Errorf("worker %d pool rebuild failed: %w", w.id, err)
	}

	w.mu.Lock()
	if w.closed {
		// Stop() ran while the fresh pool was opening: it closed the old
		// handle and expects this worker to exit. Installing the fresh pool
		// here would leak it (cleanup skips closing when Stop already
		// closed), so close it and abort the rebuild instead.
		w.mu.Unlock()
		go func() { _ = w.connFactory.Close(fresh) }()
		rebuildsFailed.Add(1)
		return fmt.Errorf("worker %d pool rebuild aborted: worker stopped", w.id)
	}
	w.dbConn = fresh
	w.mu.Unlock()
	rebuildsOK.Add(1)

	if old != nil {
		go func() { _ = w.connFactory.Close(old) }()
	}
	return nil
}

// isPlannedDropErr recognizes the fork's planned limbo / hard-drop errors
// (wrapped driver.ErrBadConn with the "planned" marker).
func isPlannedDropErr(err error) bool {
	if err == nil {
		return false
	}
	s := strings.ToLower(err.Error())
	return strings.Contains(s, "planned") &&
		(strings.Contains(s, "bad connection") || strings.Contains(s, "limbo"))
}

// isCancelErr reports shutdown/cancel noise that should not be logged as SQL failures.
func isCancelErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	s := strings.ToLower(err.Error())
	return strings.Contains(s, "operation was cancelled") ||
		strings.Contains(s, "context canceled") ||
		strings.Contains(s, "transaction has already been committed") ||
		strings.Contains(s, "transaction has already been rolled back")
}

// isDeadConnErr reports a handle this worker can no longer use, so the run
// loop stops instead of retrying against it.
func isDeadConnErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrNoConnection) || errors.Is(err, sql.ErrConnDone) {
		return true
	}
	return strings.Contains(strings.ToLower(err.Error()), "sql: database is closed")
}

// cleanup performs cleanup when the worker stops. It runs on the worker
// goroutine, before wg.Done, so nothing else reads dbConn afterwards.
func (w *Worker) cleanup() {
	w.mu.Lock()
	conn := w.dbConn
	w.dbConn = nil
	w.running = false
	stopClosed := w.closed
	w.closed = true
	w.mu.Unlock()

	// Release the derived context even when the worker exits without Stop
	// (a NewWorker that was started and died on its own, e.g. a failed pool
	// rebuild); cancel is idempotent, Stop already cancelled.
	w.cancel()

	// Stop already closed the handle; skip the redundant second close.
	if conn != nil && !stopClosed {
		w.connFactory.Close(conn)
	}
}

// GetID returns the worker ID
func (w *Worker) GetID() int {
	return w.id
}

// Done returns a channel closed when the worker goroutine has exited. A
// never-started worker's channel never closes (Start closes over failure via
// closed=true; such workers never enter the ramp set anyway).
func (w *Worker) Done() <-chan struct{} {
	return w.done
}

// IsRunning returns true if the worker is currently running
func (w *Worker) IsRunning() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.running
}

// GetErrorStats returns the shared per-session error statistics
func (w *Worker) GetErrorStats() *ops.ErrorStats {
	if w.metrics == nil {
		return nil
	}
	return w.metrics.ErrorStats()
}

// GetProfileName returns the name of the current profile
func (w *Worker) GetProfileName() string {
	return w.profile.Name()
}

// VariantAgg aggregates scenario draws for the report tables (T6).
type VariantAgg struct {
	Attempts int64
	OK       int64
	LatSumMs int64
}

// MetricsCollector collects metrics from all workers in a session.
type MetricsCollector struct {
	txSuccess atomic.Int64
	txError   atomic.Int64
	connCount atomic.Int64

	variantMu        sync.Mutex
	variantCounts    map[string]*VariantAgg
	completionCounts map[string]*VariantAgg

	// Latency histogram buckets (in milliseconds). Buckets 0-7 are the legacy
	// ranges kept for report comparability; 8-13 cover the heavy SELECT /
	// bulk DML latencies (>=2 s range, F4).
	latBuckets [14]atomic.Int64

	opMu     sync.Mutex
	opCounts map[string]int64

	// Per-unit oltp-emul aggregation (nil maps until RecordUnit is used).
	unitAgg map[string]emul.OutcomeStats

	// Distinct error message texts for the final summary top-N (bounded).
	errTextMu sync.Mutex
	errTexts  map[string]*ErrTextStat

	errorStats *ops.ErrorStats
	errorLog   *errlog.Logger
	opsLog     *opslog.Logger

	mu              sync.RWMutex
	startTime       time.Time
	lastReportTime  time.Time
	lastReportTotal int64
}

// NewMetricsCollector creates a new metrics collector
func NewMetricsCollector() *MetricsCollector {
	now := time.Now()
	return &MetricsCollector{
		opCounts:         make(map[string]int64),
		errorStats:       ops.NewErrorStats(),
		startTime:        now,
		lastReportTime:   now,
		variantCounts:    make(map[string]*VariantAgg),
		completionCounts: make(map[string]*VariantAgg),
	}
}

// RecordVariant counts one transaction under its scenario name.
func (mc *MetricsCollector) RecordVariant(sc ops.Scenario, ok bool) {
	mc.variantMu.Lock()
	defer mc.variantMu.Unlock()
	agg := mc.variantCounts[sc.IsolationName]
	if agg == nil {
		agg = &VariantAgg{}
		mc.variantCounts[sc.IsolationName] = agg
	}
	agg.Attempts++
	if ok {
		agg.OK++
	}
}

// RecordCompletion counts one transaction under its completion method.
func (mc *MetricsCollector) RecordCompletion(c ops.Completion, ok bool) {
	if os.Getenv("FB_PICKER_DEBUG") != "" {
		fmt.Printf("[record] completion=%s ok=%v\n", c, ok)
	}
	mc.variantMu.Lock()
	defer mc.variantMu.Unlock()
	agg := mc.completionCounts[string(c)]
	if agg == nil {
		agg = &VariantAgg{}
		mc.completionCounts[string(c)] = agg
	}
	agg.Attempts++
	if ok {
		agg.OK++
	}
}

// GetVariantCounts returns a copy of the scenario aggregation.
func (mc *MetricsCollector) GetVariantCounts() map[string]VariantAgg {
	mc.variantMu.Lock()
	defer mc.variantMu.Unlock()
	out := make(map[string]VariantAgg, len(mc.variantCounts))
	for k, v := range mc.variantCounts {
		out[k] = *v
	}
	return out
}

// GetCompletionCounts returns a copy of the completion-method aggregation.
func (mc *MetricsCollector) GetCompletionCounts() map[string]VariantAgg {
	mc.variantMu.Lock()
	defer mc.variantMu.Unlock()
	out := make(map[string]VariantAgg, len(mc.completionCounts))
	for k, v := range mc.completionCounts {
		out[k] = *v
	}
	return out
}

// RecordTransaction records the result of a transaction
func (mc *MetricsCollector) RecordTransaction(success bool, latency time.Duration) {
	mc.RecordTransactionNamed(success, latency, "")
}

// RecordTransactionNamed records a transaction with an optional operation name.
func (mc *MetricsCollector) RecordTransactionNamed(success bool, latency time.Duration, opName string) {
	if success {
		mc.txSuccess.Add(1)
	} else {
		mc.txError.Add(1)
	}

	latMs := int64(latency.Milliseconds())
	bucket := getLatencyBucket(latMs)
	mc.latBuckets[bucket].Add(1)

	if opName != "" {
		mc.opMu.Lock()
		mc.opCounts[opName]++
		mc.opMu.Unlock()
	}
}

// maxErrTexts bounds the distinct-message map; new kinds beyond the cap are
// dropped (counted in the taxonomy, just not kept verbatim).
const maxErrTexts = 200

// ErrTextStat aggregates one distinct error message text.
type ErrTextStat struct {
	Count     int64     `json:"count"`
	FirstSeen time.Time `json:"firstSeen"`
	LastSeen  time.Time `json:"lastSeen"`
}

// TopErrorText is one entry of the final-summary error top list.
type TopErrorText struct {
	Message   string    `json:"message"`
	Count     int64     `json:"count"`
	FirstSeen time.Time `json:"firstSeen"`
	LastSeen  time.Time `json:"lastSeen"`
}

// recordErrorText folds a raw error message into the distinct-text map.
// Messages are truncated: some server texts echo row values.
func (mc *MetricsCollector) recordErrorText(err error) {
	if err == nil {
		return
	}
	msg := err.Error()
	if len(msg) > 300 {
		msg = msg[:300]
	}
	now := time.Now()
	mc.errTextMu.Lock()
	defer mc.errTextMu.Unlock()
	if mc.errTexts == nil {
		mc.errTexts = make(map[string]*ErrTextStat)
	}
	st := mc.errTexts[msg]
	if st == nil {
		if len(mc.errTexts) >= maxErrTexts {
			return
		}
		st = &ErrTextStat{FirstSeen: now}
		mc.errTexts[msg] = st
	}
	st.Count++
	st.LastSeen = now
}

// TopErrorTexts returns the n most frequent distinct error messages.
func (mc *MetricsCollector) TopErrorTexts(n int) []TopErrorText {
	mc.errTextMu.Lock()
	out := make([]TopErrorText, 0, len(mc.errTexts))
	for msg, st := range mc.errTexts {
		out = append(out, TopErrorText{Message: msg, Count: st.Count, FirstSeen: st.FirstSeen, LastSeen: st.LastSeen})
	}
	mc.errTextMu.Unlock()
	sort.Slice(out, func(i, j int) bool {
		if out[i].Count != out[j].Count {
			return out[i].Count > out[j].Count
		}
		return out[i].Message < out[j].Message
	})
	if len(out) > n {
		out = out[:n]
	}
	return out
}

// RecordError records an error against the shared session taxonomy.
// It does not increment txError — callers already count failures via RecordTransaction.
func (mc *MetricsCollector) RecordError(err error) {
	if mc.errorStats != nil {
		mc.errorStats.RecordError(err)
	}
	mc.recordErrorText(err)
}

// SetErrorLogger attaches a file logger for SQL/command failures.
func (mc *MetricsCollector) SetErrorLogger(l *errlog.Logger) {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	mc.errorLog = l
}

// ErrorLogger returns the attached error logger, if any.
func (mc *MetricsCollector) ErrorLogger() *errlog.Logger {
	mc.mu.RLock()
	defer mc.mu.RUnlock()
	return mc.errorLog
}

// LogSQLError writes a SQL/command failure to the error log file.
func (mc *MetricsCollector) LogSQLError(workerID int, op, kind string, err error) {
	if mc == nil || err == nil {
		return
	}
	mc.mu.RLock()
	l := mc.errorLog
	mc.mu.RUnlock()
	if l == nil {
		return
	}
	l.Log(errlog.Entry{
		WorkerID: workerID,
		Op:       op,
		Kind:     kind,
		Err:      err,
	})
}

// SetOpsLog attaches the operations/transactions log for this session.
func (mc *MetricsCollector) SetOpsLog(l *opslog.Logger) {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	mc.opsLog = l
}

// OpsLog returns the attached operations log, if any.
func (mc *MetricsCollector) OpsLog() *opslog.Logger {
	mc.mu.RLock()
	defer mc.mu.RUnlock()
	return mc.opsLog
}

// SetConnectionCount sets the current connection count (absolute, not a delta).
func (mc *MetricsCollector) SetConnectionCount(n int64) {
	mc.connCount.Store(n)
}

// RecordConnectionChange is kept for callers that still pass an absolute count;
// prefer SetConnectionCount.
func (mc *MetricsCollector) RecordConnectionChange(n int64) {
	mc.SetConnectionCount(n)
}

// LatencyBucketCount is the number of histogram buckets.
const LatencyBucketCount = 14

// LatencyBucketLabels are the display labels for buckets 0..13. Buckets 0-7
// are the legacy ranges ("<5ms" .. "<1000ms"); 8-13 extend into the seconds
// range for heavy SELECT / bulk DML operations. The legacy ">=1000ms" figure
// of old reports is the sum of buckets 8..13.
var LatencyBucketLabels = [LatencyBucketCount]string{
	"<5ms", "<10ms", "<25ms", "<50ms", "<100ms", "<250ms", "<500ms", "<1000ms",
	"<2000ms", "<5000ms", "<10000ms", "<30000ms", "<60000ms", ">=60000ms",
}

// GetLatencyBucketMs maps a latency in milliseconds onto its bucket index.
func GetLatencyBucketMs(latMs int64) int {
	switch {
	case latMs < 5:
		return 0
	case latMs < 10:
		return 1
	case latMs < 25:
		return 2
	case latMs < 50:
		return 3
	case latMs < 100:
		return 4
	case latMs < 250:
		return 5
	case latMs < 500:
		return 6
	case latMs < 1000:
		return 7
	case latMs < 2000:
		return 8
	case latMs < 5000:
		return 9
	case latMs < 10000:
		return 10
	case latMs < 30000:
		return 11
	case latMs < 60000:
		return 12
	default:
		return 13
	}
}

func getLatencyBucket(latMs int64) int {
	return GetLatencyBucketMs(latMs)
}

// GetLatencyBucketCounts returns a copy of the histogram.
func (mc *MetricsCollector) GetLatencyBucketCounts() [LatencyBucketCount]int64 {
	var out [LatencyBucketCount]int64
	for i := range mc.latBuckets {
		out[i] = mc.latBuckets[i].Load()
	}
	return out
}

// GetTotalTransactions returns the total number of transactions
func (mc *MetricsCollector) GetTotalTransactions() int64 {
	return mc.txSuccess.Load() + mc.txError.Load()
}

// GetSuccessRate returns the success rate as a percentage
func (mc *MetricsCollector) GetSuccessRate() float64 {
	total := mc.GetTotalTransactions()
	if total == 0 {
		return 0.0
	}
	return float64(mc.txSuccess.Load()) / float64(total) * 100.0
}

// GetTPS returns the transactions per second since start
func (mc *MetricsCollector) GetTPS() float64 {
	mc.mu.RLock()
	elapsed := time.Since(mc.startTime).Seconds()
	mc.mu.RUnlock()
	total := mc.GetTotalTransactions()
	if elapsed <= 0 {
		return 0.0
	}
	return float64(total) / elapsed
}

// GetTPSInterval returns TPS for the interval since the last UpdateLastReportTime call.
func (mc *MetricsCollector) GetTPSInterval() float64 {
	mc.mu.RLock()
	elapsed := time.Since(mc.lastReportTime).Seconds()
	lastTotal := mc.lastReportTotal
	mc.mu.RUnlock()
	delta := mc.GetTotalTransactions() - lastTotal
	if delta < 0 {
		// A concurrent Reset rolled the totals back: this window is not
		// negative TPS, it is zero.
		delta = 0
	}
	if elapsed <= 0 {
		return 0.0
	}
	return float64(delta) / elapsed
}

// GetLatencyPercentiles returns latency percentiles
func (mc *MetricsCollector) GetLatencyPercentiles() (p50, p95, p99 int64) {
	total := mc.GetTotalTransactions()
	if total == 0 {
		return 0, 0, 0
	}

	cumulative := int64(0)
	var bucketCounts [LatencyBucketCount]int64
	for i := range mc.latBuckets {
		bucketCounts[i] = mc.latBuckets[i].Load()
	}

	p50Target := (total*50 + 99) / 100
	p95Target := (total*95 + 99) / 100
	p99Target := (total*99 + 99) / 100

	p50, p95, p99 = -1, -1, -1

	for i, count := range bucketCounts {
		cumulative += count
		bucketMs := getBucketUpperBound(i)

		if p50 == -1 && cumulative >= p50Target {
			p50 = bucketMs
		}
		if p95 == -1 && cumulative >= p95Target {
			p95 = bucketMs
		}
		if p99 == -1 && cumulative >= p99Target {
			p99 = bucketMs
		}

		if p50 != -1 && p95 != -1 && p99 != -1 {
			break
		}
	}

	if p50 == -1 {
		p50 = 1000
	}
	if p95 == -1 {
		p95 = 1000
	}
	if p99 == -1 {
		p99 = 1000
	}

	return p50, p95, p99
}

// LatencyBucketUpperBoundMs returns the upper bound of a latency bucket in
// milliseconds. Single source of truth for the bucket table: the reporting
// package derives percentiles from the same ranges the workers record into.
func LatencyBucketUpperBoundMs(bucket int) int64 {
	switch bucket {
	case 0:
		return 5
	case 1:
		return 10
	case 2:
		return 25
	case 3:
		return 50
	case 4:
		return 100
	case 5:
		return 250
	case 6:
		return 500
	case 7:
		return 1000
	case 8:
		return 2000
	case 9:
		return 5000
	case 10:
		return 10000
	case 11:
		return 30000
	case 12:
		return 60000
	default:
		return 60000
	}
}

func getBucketUpperBound(bucket int) int64 {
	return LatencyBucketUpperBoundMs(bucket)
}

// GetStats returns a summary of current statistics
func (mc *MetricsCollector) GetStats() string {
	total := mc.GetTotalTransactions()
	successRate := mc.GetSuccessRate()
	tps := mc.GetTPS()
	p50, p95, p99 := mc.GetLatencyPercentiles()

	return fmt.Sprintf("Total: %d, Success: %.1f%%, TPS: %.1f, Lat: p50=%dms p95=%dms p99=%dms",
		total, successRate, tps, p50, p95, p99)
}

// Reset resets all metrics
func (mc *MetricsCollector) Reset() {
	mc.mu.Lock()
	defer mc.mu.Unlock()

	mc.txSuccess.Store(0)
	mc.txError.Store(0)
	mc.connCount.Store(0)
	for i := range mc.latBuckets {
		mc.latBuckets[i].Store(0)
	}
	mc.opMu.Lock()
	mc.opCounts = make(map[string]int64)
	mc.unitAgg = make(map[string]emul.OutcomeStats)
	mc.opMu.Unlock()
	mc.errTextMu.Lock()
	mc.errTexts = make(map[string]*ErrTextStat)
	mc.errTextMu.Unlock()
	if mc.errorStats != nil {
		mc.errorStats.Reset()
	}
	now := time.Now()
	mc.startTime = now
	mc.lastReportTime = now
	mc.lastReportTotal = 0
}

// UpdateLastReportTime advances the interval window used by GetTPSInterval.
// Callers (reporter/collector) should invoke this after sampling interval TPS.
func (mc *MetricsCollector) UpdateLastReportTime() {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	mc.lastReportTime = time.Now()
	mc.lastReportTotal = mc.txSuccess.Load() + mc.txError.Load()
}

// GetTxSuccess returns successful transaction count
func (mc *MetricsCollector) GetTxSuccess() int64 {
	return mc.txSuccess.Load()
}

// GetTxError returns error transaction count
func (mc *MetricsCollector) GetTxError() int64 {
	return mc.txError.Load()
}

// GetConnectionCount returns the current connection count
func (mc *MetricsCollector) GetConnectionCount() int64 {
	return mc.connCount.Load()
}

// ErrorStats returns the shared error taxonomy collector.
func (mc *MetricsCollector) ErrorStats() *ops.ErrorStats {
	return mc.errorStats
}

// GetOpCounts returns a copy of per-operation transaction counts.
func (mc *MetricsCollector) GetOpCounts() map[string]int64 {
	mc.opMu.Lock()
	defer mc.opMu.Unlock()
	out := make(map[string]int64, len(mc.opCounts))
	for k, v := range mc.opCounts {
		out[k] = v
	}
	return out
}

// RecordUnit records one oltp-emul business-unit execution with its outcome
// and latency for the per-unit table. No-op for empty unit names.
func (mc *MetricsCollector) RecordUnit(unit string, latency time.Duration, outcome emul.Outcome) {
	if unit == "" {
		return
	}
	ms := latency.Milliseconds()
	mc.opMu.Lock()
	defer mc.opMu.Unlock()
	if mc.unitAgg == nil {
		mc.unitAgg = make(map[string]emul.OutcomeStats)
	}
	agg := mc.unitAgg[unit]
	switch outcome {
	case emul.OutcomeOK:
		agg.OK++
	case emul.OutcomeConflict:
		agg.Conflict++
	case emul.OutcomeRejected:
		agg.Rejected++
	default:
		agg.Failure++
	}
	agg.LatSumMs += ms
	if ms > agg.MaxMs {
		agg.MaxMs = ms
	}
	agg.N++
	mc.unitAgg[unit] = agg
}

// GetUnitStats returns a copy of the per-unit oltp-emul aggregation.
func (mc *MetricsCollector) GetUnitStats() map[string]emul.OutcomeStats {
	mc.opMu.Lock()
	defer mc.opMu.Unlock()
	out := make(map[string]emul.OutcomeStats, len(mc.unitAgg))
	for k, v := range mc.unitAgg {
		out[k] = v
	}
	return out
}

// Counters returns the cumulative transaction totals (success, error).
func (mc *MetricsCollector) Counters() (success, failed int64) {
	return mc.txSuccess.Load(), mc.txError.Load()
}

// GetStartTime returns when metrics collection started.
func (mc *MetricsCollector) GetStartTime() time.Time {
	mc.mu.RLock()
	defer mc.mu.RUnlock()
	return mc.startTime
}
