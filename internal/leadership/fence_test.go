package leadership_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire"
	"github.com/govengers/livewire/postgresadapter"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testdatabase"
)

const insertKey = `INSERT INTO api_keys (name, role, key_hash) VALUES ('fenced', 'member', decode(repeat('cd', 32), 'hex'))`

// A process that stood still while another one led has noticed nothing when it runs again: its
// lock session is not yet found lost. The session itself has to be refused (B161).
func TestASessionOfAProcessAnotherOneLedSinceIsRefused(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	leader := lead(t, newCandidate(t, url, uuid.New(), ""), nil)
	pool := newPool(t, leader.candidate)
	require.NoError(t, pool.Ping(t.Context()), "the leader's own sessions are admitted")
	test := administration(t, url)

	_, err := test.Exec(t.Context(), "UPDATE leadership SET epoch = epoch + 1 WHERE singleton") // another process led; the watcher saw nothing
	require.NoError(t, err)
	pool.Reset()
	_, err = pool.Exec(t.Context(), insertKey)
	require.ErrorIs(t, err, leadership.ErrNotLeading)
	require.Equal(t, 0, fencedKeys(t, test))
}

func fencedKeys(t *testing.T, connection *pgx.Conn) int {
	t.Helper()
	var count int
	require.NoError(t, connection.QueryRow(t.Context(), "SELECT count(*) FROM api_keys WHERE name = 'fenced'").Scan(&count))
	return count
}

// The session fence proves that no former session survives only if the raise is committed before
// the drain lists the sessions (B161).
func TestTheRaiseIsCommittedBeforeTheDrain(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	lead(t, newCandidate(t, url, installation, ""), nil).stop() // the leadership row exists
	test := administration(t, url)
	for _, statement := range []string{
		`CREATE FUNCTION hold_raise() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_advisory_xact_lock(4343); RETURN NULL; END $$`,
		`CREATE CONSTRAINT TRIGGER hold_raise AFTER UPDATE ON leadership DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION hold_raise()`,
		`SELECT pg_advisory_lock(4343)`,
	} {
		_, err := test.Exec(t.Context(), statement)
		require.NoError(t, err)
	}
	configuration, err := pgx.ParseConfig(url)
	require.NoError(t, err)
	configuration.RuntimeParams["application_name"] = leadership.SessionPrefix(installation) + "00000000000000aa"
	former, err := pgx.ConnectConfig(t.Context(), configuration)
	require.NoError(t, err)
	t.Cleanup(func() { _ = former.Close(context.WithoutCancel(t.Context())) })

	successor := newCandidate(t, url, installation, "")
	acquired := make(chan error, 1)
	go func() { acquired <- successor.Acquire(t.Context()) }()
	require.Eventually(t, func() bool {
		var waiting bool
		err := test.QueryRow(t.Context(), `SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND objid = 4343 AND NOT granted
			AND database = (SELECT oid FROM pg_database WHERE datname = current_database()))`).Scan(&waiting)
		return err == nil && waiting
	}, leaderEvent, 10*time.Millisecond, "the raise's commit")
	require.NoError(t, former.Ping(t.Context()), "no session is ended while the raise is not committed")

	_, err = test.Exec(t.Context(), "SELECT pg_advisory_unlock(4343)")
	require.NoError(t, err)
	require.NoError(t, <-acquired)
	require.Error(t, former.Ping(t.Context()), "then the drain ends the former sessions")
	successor.Close()
}

// unreplicated makes every commit of url's database wait for a synchronous standby that does not
// exist: a cancel then ends the wait, and PostgreSQL answers the commit as done, with a warning.
func unreplicated(t *testing.T, test *pgx.Conn) {
	t.Helper()
	for _, statement := range []string{`ALTER SYSTEM SET synchronous_standby_names = 'nobody'`, `SELECT pg_reload_conf()`} {
		_, err := test.Exec(t.Context(), statement)
		require.NoError(t, err)
	}
	// A commit waits only once the checkpointer took the setting over, which no setting shows: a
	// probe commits until one of its commits waits.
	probe := administration(t, test.Config().ConnString())
	deadline := time.After(leaderEvent)
	for !commitWaits(t, test, probe) {
		select {
		case <-deadline:
			t.Fatal("no commit ever waits for the standby")
		default:
		}
	}
}

// replicatedAgain lets commits wait for no standby again.
func replicatedAgain(t *testing.T, test *pgx.Conn) {
	t.Helper()
	for _, statement := range []string{`ALTER SYSTEM RESET synchronous_standby_names`, `SELECT pg_reload_conf()`} {
		_, err := test.Exec(t.Context(), statement)
		require.NoError(t, err)
	}
}

// commitWaits commits once on probe, and says whether that commit waited for the standby; it
// cancels the wait it found.
func commitWaits(t *testing.T, test, probe *pgx.Conn) bool {
	t.Helper()
	done := make(chan error, 1)
	pid := probe.PgConn().PID()
	go func() {
		// A commit waits only for what its transaction wrote before it: a transaction id alone writes
		// nothing, and waited only as the one of 32768 that extends the commit log.
		_, err := probe.Exec(t.Context(), "SELECT pg_logical_emit_message(true, 'probe', '')")
		done <- err
	}()
	for {
		select {
		case err := <-done:
			require.NoError(t, err)
			return false
		case <-time.After(10 * time.Millisecond): //nolint:forbidigo // the database has no event for a lock wait
		}
		var cancelled bool
		err := test.QueryRow(t.Context(), "SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE pid = $1 AND wait_event = 'SyncRep'", pid).Scan(&cancelled)
		if err == nil && cancelled {
			require.NoError(t, <-done)
			return true
		}
		require.ErrorIs(t, err, pgx.ErrNoRows)
	}
}

// cancelReplicationWait cancels the one commit that waits for the standby, once it does.
func cancelReplicationWait(t *testing.T, test *pgx.Conn) {
	t.Helper()
	endReplicationWait(t, test, "pg_cancel_backend")
}

// endReplicationWait ends the wait of the one commit that waits for the standby with function.
func endReplicationWait(t *testing.T, test *pgx.Conn, function string) {
	t.Helper()
	require.Eventually(t, func() bool {
		var ended bool
		err := test.QueryRow(t.Context(), "SELECT "+function+`(pid) FROM pg_stat_activity WHERE wait_event = 'SyncRep' AND backend_type = 'client backend'`).Scan(&ended)
		return err == nil && ended
	}, leaderEvent, 10*time.Millisecond, "a commit that waits for the standby")
}

// A commit PostgreSQL answers with a warning is not known to be on a second instance (B81): the
// server pauses, and a transaction's caller is told.
func TestACommitAnsweredWithAWarningPausesTheServer(t *testing.T) {
	t.Parallel()
	for name, write := range map[string]struct {
		run      func(ctx context.Context, pool *pgxpool.Pool) error
		answered error
	}{
		"a transaction": {func(ctx context.Context, pool *pgxpool.Pool) error {
			return database.InTransaction(ctx, pool, func(transaction pgx.Tx) error {
				_, err := transaction.Exec(ctx, insertKey)
				return err
			})
		}, database.ErrCommitUnconfirmed},
		"a statement of its own": {func(ctx context.Context, pool *pgxpool.Pool) error {
			_, err := pool.Exec(ctx, insertKey)
			return err
		}, nil},
		"livewire's transaction": {func(ctx context.Context, pool *pgxpool.Pool) error {
			engine, err := postgresadapter.NewTransactor(&postgresadapter.TransactorOptions{Pool: pool})
			if err != nil {
				return err
			}
			transaction, err := database.NewTransactor(engine).Begin(ctx, livewire.TransactionDetails{})
			if err != nil {
				return err
			}
			handle := transaction.Handle().(interface {
				Exec(ctx context.Context, statement string, arguments ...any) (pgconn.CommandTag, error)
			})
			if _, err := handle.Exec(ctx, insertKey); err != nil {
				return errors.Join(err, transaction.Rollback(ctx))
			}
			return transaction.Commit(ctx)
		}, database.ErrCommitUnconfirmed},
		"livewire's saved filter": {func(ctx context.Context, pool *pgxpool.Pool) error {
			store, err := postgresadapter.NewFilterStore(&postgresadapter.FilterStoreOptions{Pool: pool})
			if err != nil {
				return err
			}
			_, err = database.NewFilterStore(store).Save(ctx, &livewire.StoredFilter{
				Owner: livewire.Owner{Key: "someone"}, Resource: "runs", Hash: "a", Document: []byte(`{}`),
			})
			return err
		}, database.ErrCommitUnconfirmed},
		"a copy": {func(ctx context.Context, pool *pgxpool.Pool) error {
			_, err := pool.CopyFrom(ctx, pgx.Identifier{"api_keys"}, []string{"name", "role", "key_hash"},
				pgx.CopyFromRows([][]any{{"fenced", "member", make([]byte, 32)}}))
			return err
		}, nil},
		"a batch": {func(ctx context.Context, pool *pgxpool.Pool) error {
			batch := &pgx.Batch{}
			batch.Queue(insertKey)
			return pool.SendBatch(ctx, batch).Close()
		}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			url := testdatabase.NewRestartable(t).URL() // its own cluster: the setting is the cluster's
			leader := lead(t, newCandidate(t, url, uuid.New(), ""), nil)
			pool := newPool(t, leader.candidate)
			require.NoError(t, pool.Ping(t.Context()))
			test := administration(t, url)
			unreplicated(t, test)

			answered := make(chan error, 1)
			go func() { answered <- write.run(t.Context(), pool) }()
			cancelReplicationWait(t, test)

			err := <-answered
			if write.answered == nil {
				require.NoError(t, err, "no way to answer an error: the pause is what protects")
			} else {
				require.ErrorIs(t, err, write.answered)
			}
			require.ErrorIs(t, leader.Available(), leadership.ErrNotLeading, "paused before the caller went on")
			testapplication.Receive(t, leader.paused, leaderEvent, "the pause")
			require.Equal(t, 1.0, metric(t, leader.candidate, "builder_leadership_pauses_total", "unsettled"))
		})
	}
}

// A commit PostgreSQL refused wrote nothing, whatever it warned of before: nothing is unknown.
func TestACommitTheDatabaseRefusedPausesNoServer(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	leader := lead(t, newCandidate(t, url, uuid.New(), ""), nil)
	pool := newPool(t, leader.candidate)
	test := administration(t, url)
	for _, statement := range []string{
		`CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS
			$$ BEGIN RAISE WARNING 'about to refuse'; RAISE EXCEPTION 'refused'; END $$`,
		`CREATE CONSTRAINT TRIGGER refuse AFTER INSERT ON api_keys DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION refuse()`,
	} {
		_, err := test.Exec(t.Context(), statement)
		require.NoError(t, err)
	}

	err := database.InTransaction(t.Context(), pool, func(transaction pgx.Tx) error {
		_, err := transaction.Exec(t.Context(), insertKey)
		return err
	})
	var refused *pgconn.PgError
	require.ErrorAs(t, err, &refused)
	require.Equal(t, "refused", refused.Message)
	require.NotErrorIs(t, err, database.ErrCommitUnconfirmed)
	require.NoError(t, leader.Available())
	require.Equal(t, 0.0, metric(t, leader.candidate, "builder_leadership_pauses_total", "unsettled"))
	require.Equal(t, 0, fencedKeys(t, test))
}

// A raise the database answers with a warning may be lost in a failover: the server does not lead
// on it.
func TestARaiseAnsweredWithAWarningIsNoLeadership(t *testing.T) {
	t.Parallel()
	url := testdatabase.NewRestartable(t).URL()
	installation := uuid.New()
	lead(t, newCandidate(t, url, installation, ""), nil).stop()
	test := administration(t, url)
	unreplicated(t, test)

	successor := newCandidate(t, url, installation, "")
	acquired := make(chan error, 1)
	go func() { acquired <- successor.Acquire(t.Context()) }()
	cancelReplicationWait(t, test)

	require.ErrorIs(t, <-acquired, database.ErrCommitUnconfirmed)
	require.Equal(t, leadership.StateStandby, state(successor))
}

// warnedPool is a leading server on a cluster of the test's own, whose commits wait for a standby
// nobody is.
func warnedPool(t *testing.T) (*running, *pgxpool.Pool, *pgx.Conn) {
	t.Helper()
	url := testdatabase.NewRestartable(t).URL()
	leader := lead(t, newCandidate(t, url, uuid.New(), ""), nil)
	pool := newPool(t, leader.candidate)
	require.NoError(t, pool.Ping(t.Context()))
	test := administration(t, url)
	unreplicated(t, test)
	return leader, pool, test
}

// An error of the client's own says nothing against the commit the database warned of.
func TestAWarnedCommitPausesTheServerWhateverTheClientMakesOfItsResult(t *testing.T) {
	t.Parallel()
	for name, write := range map[string]func(ctx context.Context, pool *pgxpool.Pool) error{
		"a scan that fails": func(ctx context.Context, pool *pgxpool.Pool) error {
			var number int
			return pool.QueryRow(ctx, insertKey+" RETURNING name").Scan(&number)
		},
		"a batch callback that fails": func(ctx context.Context, pool *pgxpool.Pool) error {
			batch := &pgx.Batch{}
			batch.Queue(insertKey + " RETURNING name").QueryRow(func(row pgx.Row) error {
				var number int
				return row.Scan(&number)
			})
			return pool.SendBatch(ctx, batch).Close()
		},
		"a batch callback that fails with another session's database error": func(ctx context.Context, pool *pgxpool.Pool) error {
			batch := &pgx.Batch{}
			batch.Queue(insertKey + " RETURNING name").QueryRow(func(pgx.Row) error {
				_, err := pool.Exec(ctx, "SELECT 1/0")
				return err
			})
			return pool.SendBatch(ctx, batch).Close()
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			leader, pool, test := warnedPool(t)
			answered := make(chan error, 1)
			go func() { answered <- write(t.Context(), pool) }()
			cancelReplicationWait(t, test)
			require.Error(t, <-answered, "the client's own")
			require.ErrorIs(t, leader.Available(), leadership.ErrNotLeading)
			testapplication.Receive(t, leader.paused, leaderEvent, "the pause")
			require.Equal(t, 1.0, metric(t, leader.candidate, "builder_leadership_pauses_total", "unsettled"))
		})
	}
}

// A backend ended while it waits for the standby has committed on the primary.
func TestASessionEndedInItsCommitsWaitPausesTheServer(t *testing.T) {
	t.Parallel()
	for name, write := range map[string]func(ctx context.Context, pool *pgxpool.Pool) error{
		"a batch": func(ctx context.Context, pool *pgxpool.Pool) error {
			batch := &pgx.Batch{}
			batch.Queue(insertKey)
			return pool.SendBatch(ctx, batch).Close()
		},
		"a copy": func(ctx context.Context, pool *pgxpool.Pool) error {
			_, err := pool.CopyFrom(ctx, pgx.Identifier{"api_keys"}, []string{"name", "role", "key_hash"},
				pgx.CopyFromRows([][]any{{"fenced", "member", make([]byte, 32)}}))
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			leader, pool, test := warnedPool(t)
			answered := make(chan error, 1)
			go func() { answered <- write(t.Context(), pool) }()
			endReplicationWait(t, test, "pg_terminate_backend")
			t.Log("answered:", <-answered) // whatever it says: the backend is gone
			require.ErrorIs(t, leader.Available(), leadership.ErrNotLeading)
		})
	}
}

// A role or a database that asks for errors only would hide the warning: every session asks for
// warnings over it.
func TestADefaultThatSilencesWarningsHidesNoUnreplicatedCommit(t *testing.T) {
	t.Parallel()
	url := testdatabase.NewRestartable(t).URL()
	installation := uuid.New()
	_, err := administration(t, url).Exec(t.Context(), "ALTER ROLE CURRENT_USER SET client_min_messages = error")
	require.NoError(t, err)
	leader := lead(t, newCandidate(t, url, installation, ""), nil)
	pool := newPool(t, leader.candidate)
	require.NoError(t, pool.Ping(t.Context()))
	test := administration(t, url)
	unreplicated(t, test)

	answered := make(chan error, 1)
	go func() {
		answered <- database.InTransaction(t.Context(), pool, func(transaction pgx.Tx) error {
			_, err := transaction.Exec(t.Context(), insertKey)
			return err
		})
	}()
	cancelReplicationWait(t, test)
	err = <-answered
	require.ErrorIs(t, err, database.ErrCommitUnconfirmed)
	require.ErrorContains(t, err, "synchronous replication", "an operator can tell it from another warning")
	require.ErrorContains(t, err, "SQLSTATE")
	leader.stop()

	successor := newCandidate(t, url, installation, "")
	acquired := make(chan error, 1)
	go func() { acquired <- successor.Acquire(t.Context()) }()
	cancelReplicationWait(t, test)
	require.ErrorIs(t, <-acquired, database.ErrCommitUnconfirmed, "the lock session is told too")
}

// A session that is quieter all the same is never used, and its server does not lead.
func TestASessionThatGetsNoWarningsIsRefused(t *testing.T) {
	t.Parallel()
	url := testdatabase.NewRestartable(t).URL()
	installation := uuid.New()
	leader := lead(t, newCandidate(t, url, installation, ""), nil)
	pool := newPool(t, leader.candidate)
	test := administration(t, url)
	for _, statement := range []string{
		`CREATE FUNCTION silence() RETURNS event_trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM set_config('client_min_messages', 'error', false); END $$`,
		`CREATE EVENT TRIGGER silence ON login EXECUTE FUNCTION silence()`,
	} {
		_, err := test.Exec(t.Context(), statement)
		require.NoError(t, err)
	}
	pool.Reset()
	_, err := pool.Exec(t.Context(), insertKey)
	require.ErrorIs(t, err, database.ErrQuietSession)
	leader.stop()
	require.ErrorIs(t, newCandidate(t, url, installation, "").Acquire(t.Context()), database.ErrQuietSession)
	require.ErrorIs(t, leadership.MigrateAlone(t.Context(), url, repository.NewLeadershipRepository(), database.MigrateSession),
		database.ErrQuietSession)
}

// What the database URL names otherwise never reaches the server: the drain finds every session,
// and each is told of its warnings.
func TestTheSessionsOwnParametersStandOverTheDatabaseURLs(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	other := url + "&Application_Name=worker&Client_Min_Messages=error"
	installation := uuid.New()
	// The server sees either spelling first at random: every attempt must come out the same.
	for range 8 {
		leader := newCandidate(t, other, installation, "")
		require.NoError(t, leader.Acquire(t.Context()))
		pool := newPool(t, leader)
		var name, messages string
		require.NoError(t, pool.QueryRow(t.Context(),
			"SELECT current_setting('application_name'), current_setting('client_min_messages')").Scan(&name, &messages))
		require.Equal(t, leader.ApplicationName(), name)
		require.Equal(t, "warning", messages)
		pool.Close()
		leader.Close()
	}
}

// A login trigger renames the session or lets it commit without a second instance: what is
// effective counts, and such a session is never used, nor does its server lead.
func TestASessionThatIsNotAsTheLeadershipNeedsItIsRefused(t *testing.T) {
	t.Parallel()
	for name, refused := range map[string]struct {
		setting  string
		value    string
		standbys bool
	}{
		"renamed":                                {setting: "application_name", value: "worker"},
		"committing locally with standbys":       {setting: "synchronous_commit", value: "local", standbys: true},
		"committing on a written standby's word": {setting: "synchronous_commit", value: "remote_write", standbys: true},
		"not waiting at all with standbys":       {setting: "synchronous_commit", value: "off", standbys: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			url := testdatabase.NewRestartable(t).URL()
			installation := uuid.New()
			candidate := func() *candidate {
				return newCandidateWith(t, url, installation, func(options *leadership.Options) { options.Standbys = refused.standbys })
			}
			leader := lead(t, candidate(), nil)
			pool := newPool(t, leader.candidate)
			test := administration(t, url)
			for _, statement := range []string{
				`CREATE FUNCTION configure() RETURNS event_trigger LANGUAGE plpgsql AS
					$$ BEGIN PERFORM set_config('` + refused.setting + `', '` + refused.value + `', false); END $$`,
				`CREATE EVENT TRIGGER configure ON login EXECUTE FUNCTION configure()`,
			} {
				_, err := test.Exec(t.Context(), statement)
				require.NoError(t, err)
			}
			pool.Reset()
			_, err := pool.Exec(t.Context(), insertKey)
			require.ErrorIs(t, err, leadership.ErrSessionSettings)
			require.ErrorContains(t, err, refused.setting+" is "+refused.value)
			leader.stop()
			err = candidate().Acquire(t.Context())
			require.ErrorIs(t, err, leadership.ErrSessionSettings)
			require.ErrorContains(t, err, refused.setting+" is "+refused.value)
		})
	}
}

// A reload of the database server's configuration loosens no session that was admitted: not one of
// the pool, nor the lock session of a server that waits to lead.
func TestAReloadLoosensNoAdmittedSession(t *testing.T) {
	t.Parallel()
	url := testdatabase.NewRestartable(t).URL()
	installation := uuid.New()
	// Nothing else may commit, or wait for a standby, while the test looks for the raise's wait.
	timing := leadership.DefaultTiming()
	timing.Confirm, timing.Unconfirmed, timing.Report, timing.Still = time.Hour, time.Hour, time.Hour, time.Hour
	candidate := func() *candidate {
		return newCandidateWith(t, url, installation, func(options *leadership.Options) { options.Standbys, options.Timing = true, &timing })
	}
	leader := lead(t, candidate(), nil)
	admitted, err := newPool(t, leader.candidate).Acquire(t.Context())
	require.NoError(t, err)
	defer admitted.Release()
	test := administration(t, url)
	successor := candidate()
	acquired := make(chan error, 1)
	go func() { acquired <- successor.Acquire(t.Context()) }()
	require.Eventually(t, func() bool {
		var waiting bool
		err := test.QueryRow(t.Context(), "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = $1)", successor.ApplicationName()+":k").Scan(&waiting)
		return err == nil && waiting
	}, leaderEvent, 10*time.Millisecond, "the successor asks for the lock")
	require.Eventually(t, func() bool {
		var reported int
		err := test.QueryRow(t.Context(), "SELECT count(*) FROM server_processes WHERE process = $1", successor.Process()).Scan(&reported)
		return err == nil && reported == 1
	}, leaderEvent, 10*time.Millisecond, "the successor's one report") // the leader's came before its tables
	unreplicated(t, test)

	for _, statement := range []string{
		`ALTER SYSTEM SET synchronous_commit = local`, `ALTER SYSTEM SET work_mem = '5MB'`, `SELECT pg_reload_conf()`,
	} {
		_, err := test.Exec(t.Context(), statement)
		require.NoError(t, err)
	}
	var level string
	require.Eventually(t, func() bool {
		var memory string // tells that this very session took the reload over
		err := admitted.QueryRow(t.Context(), "SELECT current_setting('work_mem'), current_setting('synchronous_commit')").Scan(&memory, &level)
		return err == nil && memory == "5MB"
	}, leaderEvent, 10*time.Millisecond, "the reload")
	require.Equal(t, "on", level)

	admitted.Release()
	leader.stop()
	cancelReplicationWait(t, test) // the successor's raise still waits for a second instance
	// The warned raise is no leadership: the successor asks again, on a new session, which the
	// reload did reach and which is refused.
	require.ErrorIs(t, <-acquired, leadership.ErrSessionSettings)
	require.Contains(t, fmt.Sprint(successor.events.Matching("name", "leadership.standby")),
		database.ErrCommitUnconfirmed.Error())
}

// Without standbys nothing is demanded of synchronous_commit, as before.
func TestWithoutStandbysASessionMayCommitLocally(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t) + "&synchronous_commit=local"
	leader := lead(t, newCandidate(t, url, uuid.New(), ""), nil)
	_, err := newPool(t, leader.candidate).Exec(t.Context(), insertKey)
	require.NoError(t, err)
}

// The read a session is admitted by waits for nobody longer than its bound: pgx connects on a
// context no caller ends.
func TestAnAdmissionThatWaitsIsGivenUp(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	leader := lead(t, newCandidate(t, url, uuid.New(), ""), nil)
	pool := newPool(t, leader.candidate)
	pool.Reset()
	holder, err := administration(t, url).Begin(t.Context())
	require.NoError(t, err)
	_, err = holder.Exec(t.Context(), "LOCK TABLE leadership IN ACCESS EXCLUSIVE MODE")
	require.NoError(t, err)
	t.Cleanup(func() { _ = holder.Rollback(context.WithoutCancel(t.Context())) })

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	_, err = pool.Exec(ctx, "SELECT 1")
	require.Error(t, err)
	require.Eventually(t, func() bool { return pool.Stat().ConstructingConns() == 0 }, 15*time.Second, 20*time.Millisecond,
		"the slot is free again")
}

// A migration's warned commit fails it: a server never leads on a schema a failover may lose.
func TestAWarnedMigrationFails(t *testing.T) {
	t.Parallel()
	url := testdatabase.NewRestartable(t).URL()
	test := administration(t, url)
	unreplicated(t, test)
	migrated := make(chan error, 1)
	go func() {
		migrated <- leadership.MigrateAlone(t.Context(), url, repository.NewLeadershipRepository(), database.MigrateSession)
	}()
	for {
		select {
		case err := <-migrated:
			require.ErrorIs(t, err, database.ErrCommitUnconfirmed)
			return
		case <-time.After(10 * time.Millisecond): //nolint:forbidigo // the database has no event for a lock wait
		}
		var ended int // every commit of the migration waits in turn
		require.NoError(t, test.QueryRow(t.Context(), `SELECT count(pg_cancel_backend(pid)) FROM pg_stat_activity WHERE wait_event = 'SyncRep' AND backend_type = 'client backend'`).Scan(&ended))
	}
}

// A session that breaks under a batch or a copy pauses the server, as under any statement.
func TestABatchOrACopyWhoseSessionBreaksPausesTheServer(t *testing.T) {
	t.Parallel()
	for name, write := range map[string]func(ctx context.Context, pool *pgxpool.Pool) error{
		"a batch": func(ctx context.Context, pool *pgxpool.Pool) error {
			batch := &pgx.Batch{}
			batch.Queue(insertKey)
			return pool.SendBatch(ctx, batch).Close()
		},
		"a copy": func(ctx context.Context, pool *pgxpool.Pool) error {
			_, err := pool.CopyFrom(ctx, pgx.Identifier{"api_keys"}, []string{"name", "role", "key_hash"},
				pgx.CopyFromRows([][]any{{"fenced", "member", make([]byte, 32)}}))
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			url := postgres.Database(t)
			leader := lead(t, newCandidate(t, url, uuid.New(), ""), nil)
			pool := newPool(t, leader.candidate)
			require.NoError(t, pool.Ping(t.Context()))
			test := administration(t, url)
			for _, statement := range []string{
				`CREATE FUNCTION stall() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(60); RETURN NEW; END $$`,
				`CREATE TRIGGER stall BEFORE INSERT ON api_keys FOR EACH ROW EXECUTE FUNCTION stall()`,
			} {
				_, err := test.Exec(t.Context(), statement)
				require.NoError(t, err)
			}
			answered := make(chan error, 1)
			go func() { answered <- write(t.Context(), pool) }()
			require.Eventually(t, func() bool {
				var ended bool
				err := test.QueryRow(t.Context(), `SELECT pg_terminate_backend(pid) FROM pg_stat_activity
					WHERE wait_event = 'PgSleep' AND datname = current_database()`).Scan(&ended)
				return err == nil && ended
			}, leaderEvent, 10*time.Millisecond, "the write that stalls")
			require.Error(t, <-answered)
			testapplication.Receive(t, leader.paused, leaderEvent, "the pause")
			require.Equal(t, 1.0, metric(t, leader.candidate, "builder_leadership_pauses_total", "statement"))
		})
	}
}
