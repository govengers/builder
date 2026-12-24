package database

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// A commit can succeed and still not be safe: PostgreSQL ends a commit's wait for a synchronous
// standby on a cancel, keeps the commit on the primary alone and answers it as done, with a
// warning (B81). A warning on a statement that committed is therefore an unknown outcome, told
// to the watcher like any other and to the caller as ErrCommitUnconfirmed.

// ErrCommitUnconfirmed is a commit the database answered with a warning (B81): it may not be on
// a second instance, so whether it holds is unknown.
var ErrCommitUnconfirmed = errors.New("the database answered the commit with a warning: its outcome is unknown")

// A warning reaches a client only while client_min_messages lets it: every watched connection
// asks for warnings at its start, over whatever the database URL, a role or a database sets, and
// is refused when the server answers a quieter level (RefuseQuiet).

// ErrQuietSession is a session that would not be told of a warned commit.
var ErrQuietSession = errors.New("the database sends this session no warnings: client_min_messages must be warning or louder")

// RefuseQuiet fails with ErrQuietSession for a client_min_messages quieter than warning.
func RefuseQuiet(level string) error {
	switch level {
	case "error", "fatal", "panic":
		return fmt.Errorf("client_min_messages is %s: %w", level, ErrQuietSession)
	}
	return nil
}

// WatchStatements makes the connections of configuration report to watcher, which may be nil,
// what a statement left unknown, and makes their warned commits fail for a caller that commits
// through this package.
func WatchStatements(configuration *pgx.ConnConfig, watcher Watcher) {
	configuration.Tracer = queryTracer{watcher: watcher}
	configuration.OnNotice = noteWarning
	SetParameter(configuration, "client_min_messages", "warning")
}

// SetParameter makes value the one setting of name the connections of configuration start with.
// PostgreSQL reads names in any case, and the database URL may spell one another way.
func SetParameter(configuration *pgx.ConnConfig, name, value string) {
	for other := range configuration.RuntimeParams {
		if strings.EqualFold(other, name) {
			delete(configuration.RuntimeParams, other)
		}
	}
	configuration.RuntimeParams[name] = value
}

// warnedKey marks, in a connection's CustomData, that the running statement was warned.
const warnedKey = "builder.warned"

func noteWarning(connection *pgconn.PgConn, notice *pgconn.Notice) {
	if notice.SeverityUnlocalized == "WARNING" {
		connection.CustomData()[warnedKey] = fmt.Errorf("%w: %s (SQLSTATE %s)", ErrCommitUnconfirmed, notice.Message, notice.Code)
	}
}

// forgetWarning drops a warning of before the statement that starts, one of the connect among
// them.
func forgetWarning(connection *pgx.Conn) {
	delete(connection.PgConn().CustomData(), warnedKey)
}

// unconfirmedKey holds, in the context of a commit, where its statement notes that it was warned.
type unconfirmedKey struct{}

// Confirmed runs commit, a commit or a statement that commits by itself, maybe more than once, and
// answers ErrCommitUnconfirmed, joined to commit's own error, when one of its commits was warned.
// PostgreSQL commits a statement after it reported it done: the warning comes behind it.
func Confirmed(ctx context.Context, commit func(ctx context.Context) error) error {
	var warned error
	err := commit(context.WithValue(ctx, unconfirmedKey{}, &warned))
	return errors.Join(warned, err)
}

// judgeWarning reports a warned statement that left no transaction open: a commit or a statement
// outside a transaction. No error of the latter says it did not commit: the client's own (a scan,
// a callback) may be anything, the database's error of another session among them. A commit has no
// such error, so one the database refused is not judged (TraceQueryEnd).
func (t queryTracer) judgeWarning(ctx context.Context, connection *pgx.Conn) {
	warned, _ := connection.PgConn().CustomData()[warnedKey].(error)
	forgetWarning(connection)
	if warned == nil || connection.PgConn().TxStatus() != 'I' {
		return
	}
	if noted, committing := ctx.Value(unconfirmedKey{}).(*error); committing {
		*noted = warned
	}
	if t.watcher != nil {
		t.watcher.Unsettled(connection, warned)
	}
}

// judgeEnd is the end of a batch or a copy: a warned commit, or a session that broke under it.
func (t queryTracer) judgeEnd(ctx context.Context, connection *pgx.Conn, err error) {
	t.judgeWarning(ctx, connection)
	if err != nil && t.watcher != nil && ctx.Err() == nil && connection.IsClosed() {
		t.watcher.Lost(connection)
	}
}

// A batch and a copy outside a transaction commit like a statement of their own.

func (queryTracer) TraceBatchStart(ctx context.Context, connection *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	forgetWarning(connection)
	return ctx
}

func (queryTracer) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}

func (t queryTracer) TraceBatchEnd(ctx context.Context, connection *pgx.Conn, data pgx.TraceBatchEndData) {
	t.judgeEnd(ctx, connection, data.Err)
}

func (queryTracer) TraceCopyFromStart(ctx context.Context, connection *pgx.Conn, _ pgx.TraceCopyFromStartData) context.Context {
	forgetWarning(connection)
	return ctx
}

func (t queryTracer) TraceCopyFromEnd(ctx context.Context, connection *pgx.Conn, data pgx.TraceCopyFromEndData) {
	t.judgeEnd(ctx, connection, data.Err)
}
