package repository_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/govengers/livewire/postgresadapter"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/testapplication"
)

// endedRuns makes ended runs of one project by copying a green one, so a removal over the files'
// total has any number of them to take.
type endedRuns struct {
	repositories *testapplication.Repositories
	pool         *pgxpool.Pool
	green        model.Run
}

func newEndedRuns(t *testing.T) endedRuns {
	t.Helper()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	source := queuedRun(t, repositories)
	_, err := repositories.Runs.Move(context.Background(), source.ID, "startRun", func(current model.Run) (model.Run, error) { return current.Started(startOf(current)) })
	require.NoError(t, err)
	green, err := repositories.Runs.Move(context.Background(), source.ID, "finishRun", func(current model.Run) (model.Run, error) {
		return current.Finished(model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})
	})
	require.NoError(t, err)
	// a loaded host takes longer for a removal's statement than the server allows it, which would
	// leave a run to the next removal
	repository.SetRemovalStatementTime(repositories.RunBlobs, "1min")
	return endedRuns{repositories: repositories, pool: pool, green: *green}
}

// add makes count runs, each ended that long ago and naming one byte of its own, oldest first.
func (e endedRuns) add(t *testing.T, count int, ago time.Duration) []uuid.UUID {
	t.Helper()
	ids := make([]uuid.UUID, count)
	for index := range ids {
		ids[index] = uuid.Must(uuid.NewV7())
	}
	_, err := e.pool.Exec(t.Context(),
		"INSERT INTO runs SELECT (jsonb_populate_record(runs, jsonb_build_object('id', added.id))).* FROM runs, unnest($2::uuid[]) AS added (id) WHERE runs.id = $1",
		e.green.ID, ids)
	require.NoError(t, err)
	_, err = e.pool.Exec(t.Context(),
		"UPDATE run_files SET ended_at = now() - make_interval(secs => $2) + added.at * interval '1 millisecond' FROM unnest($1::uuid[]) WITH ORDINALITY AS added (id, at) WHERE run_id = added.id",
		ids, ago.Seconds())
	require.NoError(t, err)
	_, err = e.pool.Exec(t.Context(),
		"INSERT INTO run_blobs (run_id, name, sha256, bytes, executable, transient) SELECT id, 'own', lpad(replace(id::text, '-', ''), 64, '0'), 1, false, false FROM unnest($1::uuid[]) AS added (id)", ids)
	require.NoError(t, err)
	return ids
}

// name gives run a file of one byte; letter says which.
func (e endedRuns) name(t *testing.T, run uuid.UUID, letter string) {
	t.Helper()
	_, err := e.pool.Exec(t.Context(), "INSERT INTO run_blobs (run_id, name, sha256, bytes, executable, transient) VALUES ($1, $2, $3, 1, false, false)",
		run, letter, strings.Repeat(letter, 64))
	require.NoError(t, err)
}

// open is a run that has not ended: it has no record of an end and nothing of it goes.
func (e endedRuns) open(t *testing.T) uuid.UUID {
	t.Helper()
	id := e.add(t, 1, 0)[0]
	for _, statement := range []string{"DELETE FROM run_blobs WHERE run_id = $1", "DELETE FROM run_files WHERE run_id = $1"} {
		_, err := e.pool.Exec(t.Context(), statement, id)
		require.NoError(t, err)
	}
	return id
}

// afterQuery runs then after every query of the pool whose text holds part.
type afterQuery struct {
	part string
	then func()
}

type queryText struct{}

func (a afterQuery) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	return context.WithValue(ctx, queryText{}, data.SQL)
}

func (a afterQuery) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryEndData) {
	if text, _ := ctx.Value(queryText{}).(string); strings.Contains(text, a.part) {
		a.then()
	}
}

// watched is the repository of the files over a pool that runs then after each query holding part.
func (e endedRuns) watched(t *testing.T, part string, then func()) *repository.RunBlobRepository {
	t.Helper()
	config := e.pool.Config()
	config.ConnConfig.Tracer = afterQuery{part: part, then: then}
	pool, err := pgxpool.NewWithConfig(t.Context(), config)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	audit, err := postgresadapter.NewAuditStore(&postgresadapter.AuditStoreOptions{Pool: pool})
	require.NoError(t, err)
	blobs, err := repository.NewRunBlobRepository(&repository.RunBlobRepositoryOptions{Pool: pool, Auditor: audit})
	require.NoError(t, err)
	return blobs
}

// asServed is the repository of the files as the server makes it, with its bound of a statement.
func (e endedRuns) asServed(t *testing.T) *repository.RunBlobRepository {
	t.Helper()
	return e.watched(t, "no query holds this", nil)
}

// The total and what goes are of one snapshot: a file an open run replaces while a removal looks
// takes no more runs' files with it, and what is said to be freed is never below nothing (B144).
func TestARemovalTakesNoMoreForAFileReplacedWhileItLooks(t *testing.T) {
	t.Parallel()
	runs := newEndedRuns(t)
	open := runs.open(t)
	runs.name(t, open, "c")
	oldest := runs.add(t, 1, 2*time.Hour)[0]
	runs.add(t, 1, time.Hour)
	// the green run the others are copies of names nothing; three bytes are named, two may be
	var replaced sync.Once
	blobs := runs.watched(t, "name: GetNamedBlobBytes", func() {
		replaced.Do(func() {
			// the open run now names the oldest run's file instead of its own: two bytes
			_, err := runs.pool.Exec(context.Background(),
				"UPDATE run_blobs SET sha256 = (SELECT sha256 FROM run_blobs WHERE run_id = $2) WHERE run_id = $1", open, oldest)
			require.NoError(t, err)
		})
	})

	trim, err := blobs.RemoveOverTotal(t.Context(), 2)

	require.NoError(t, err)
	require.Empty(t, trim.Runs, "two bytes are named once the file is replaced")
	require.GreaterOrEqual(t, trim.Freed, int64(0))
}

// The record is summed while no run is held: an answer never waits for a sum over every file.
func TestNoRunIsHeldWhileTheRecordIsSummed(t *testing.T) {
	t.Parallel()
	runs := newEndedRuns(t)
	runs.add(t, 2, time.Hour)
	var summed int
	blobs := runs.watched(t, "name: GetNamedBlobBytes", func() {
		summed++
		_, err := runs.pool.Exec(context.Background(), "SELECT FROM run_files FOR UPDATE NOWAIT")
		require.NoError(t, err, "a run is held")
	})

	_, err := blobs.RemoveOverTotal(t.Context(), 0)
	require.NoError(t, err)
	_, _, err = blobs.NamedBytes(t.Context())

	require.NoError(t, err)
	require.Positive(t, summed)
}

// A removal goes in batches of its own transactions: one that waits for a row another holds is
// left to the next removal, and the others go.
func TestABatchThatWaitsIsLeftAndTheOthersGo(t *testing.T) {
	t.Parallel()
	runs := newEndedRuns(t)
	ids := runs.add(t, 450, time.Hour)
	transaction, err := runs.pool.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = transaction.Rollback(context.WithoutCancel(t.Context())) }() // only holds the row
	_, err = transaction.Exec(t.Context(), "SELECT FROM run_blobs WHERE run_id = $1 FOR UPDATE", ids[0])
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	trim, err := runs.repositories.RunBlobs.RemoveOverTotal(ctx, 0)

	require.NoError(t, err)
	require.Equal(t, ids[200:], trim.Runs, "the batch with the held row stays, the next two go, oldest first")
	require.EqualValues(t, 250, trim.Freed)
}

// Only a run that frees something loses its files: one that names only what a run that stays names
// keeps them. What goes is named oldest end first, and the audit says what was marked (INT-002).
func TestARunThatWouldFreeNothingKeepsItsFiles(t *testing.T) {
	t.Parallel()
	runs := newEndedRuns(t)
	open := runs.open(t)
	runs.name(t, open, "c")
	// the runs are made youngest first, so the order they end in is not the order they are stored in
	younger, older := runs.add(t, 1, time.Hour)[0], runs.add(t, 1, 2*time.Hour)[0]
	copied := runs.add(t, 1, 3*time.Hour)[0]
	_, err := runs.pool.Exec(t.Context(), "UPDATE run_blobs SET sha256 = $2 WHERE run_id = $1", copied, strings.Repeat("c", 64))
	require.NoError(t, err)

	trim, err := runs.repositories.RunBlobs.RemoveOverTotal(t.Context(), 1)

	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{older, younger}, trim.Runs)
	require.EqualValues(t, 2, trim.Freed)
	var audited string
	require.NoError(t, runs.pool.QueryRow(t.Context(),
		"SELECT parameters::text FROM livewire_audit WHERE mutation = 'removeRunBlobsOverTotal'").Scan(&audited))
	var entry struct {
		Runs []struct {
			ID     uuid.UUID `json:"id"`
			Fields []struct {
				Field  string     `json:"field"`
				Before *time.Time `json:"before"`
				After  *time.Time `json:"after"`
			} `json:"fields"`
		} `json:"runs"`
	}
	require.NoError(t, json.Unmarshal([]byte(audited), &entry))
	require.Len(t, entry.Runs, 2)
	for index, run := range []uuid.UUID{older, younger} {
		var marked time.Time
		require.NoError(t, runs.pool.QueryRow(t.Context(), "SELECT blobs_removed_at FROM run_files WHERE run_id = $1", run).Scan(&marked))
		require.Equal(t, run, entry.Runs[index].ID)
		require.Len(t, entry.Runs[index].Fields, 1)
		field := entry.Runs[index].Fields[0]
		require.Equal(t, "blobsRemovedAt", field.Field)
		require.Nil(t, field.Before)
		require.NotNil(t, field.After)
		require.True(t, marked.Equal(*field.After), "the audit says when the run was marked")
	}
}

// holdAt makes every write of run_blobs of that kind wait for the advisory lock 4242, and answers a
// transaction that holds it.
func (e endedRuns) holdAt(t *testing.T, kind string) pgx.Tx {
	t.Helper()
	_, err := e.pool.Exec(t.Context(), `
		CREATE FUNCTION hold_blobs() RETURNS trigger LANGUAGE plpgsql SET lock_timeout = 0 AS $$
		BEGIN PERFORM pg_advisory_xact_lock(4242); RETURN NULL; END $$;
		CREATE TRIGGER hold_blobs BEFORE `+kind+` ON run_blobs FOR EACH STATEMENT EXECUTE FUNCTION hold_blobs();`)
	require.NoError(t, err)
	transaction, err := e.pool.Begin(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { _ = transaction.Rollback(context.Background()) }) // a test that failed
	_, err = transaction.Exec(t.Context(), "SELECT pg_advisory_xact_lock(4242)")
	require.NoError(t, err)
	return transaction
}

// waiting waits until that many sessions of the database wait for a lock.
func (e endedRuns) waiting(t *testing.T, sessions int) {
	t.Helper()
	require.Eventually(t, func() bool {
		var waiting int
		err := e.pool.QueryRow(context.Background(), "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'").Scan(&waiting)
		return err == nil && waiting >= sessions
	}, testapplication.AwaitDeadline, 10*time.Millisecond)
}

// answer answers a queued run from the green run, which names one file.
func (e endedRuns) answer(t *testing.T) func() error {
	t.Helper()
	recipe := checkRecipe()
	key := model.AnswerKey{
		Project: e.green.ProjectID, Tree: commitHash, WorkspaceCommit: commitHash, ImageDigest: imageDigest, ExecutionPolicy: policy,
		Command: recipe.Command, Kind: recipe.Kind, Timeout: recipe.Timeout,
	}
	queued := anotherQueuedRun(t, e.repositories)
	return func() error {
		_, err := e.repositories.Runs.Answer(context.Background(), queued, key, time.Hour, func(current model.Run) (model.Run, error) {
			return current.Answered(e.green, key, time.Now())
		})
		return err
	}
}

// A removal skips a source an answer holds, without waiting for it (B144, B74).
func TestARemovalLeavesTheSourceAnAnswerHolds(t *testing.T) {
	t.Parallel()
	runs := newEndedRuns(t)
	runs.name(t, runs.green.ID, "a")
	other := runs.add(t, 1, time.Hour)[0]
	answer := runs.answer(t)
	hold := runs.holdAt(t, "INSERT")
	answered := make(chan error, 1)
	go func() { answered <- answer() }()
	runs.waiting(t, 1)

	trim, err := runs.repositories.RunBlobs.RemoveOverTotal(t.Context(), 0)

	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{other}, trim.Runs)
	require.NoError(t, hold.Commit(t.Context()))
	require.NoError(t, testapplication.Receive(t, answered, testapplication.AwaitDeadline, "the answer"))
}

// An answer that comes while a removal holds its source waits for it and then finds the files gone.
func TestAnAnswerWaitsForTheRemovalOfItsSource(t *testing.T) {
	t.Parallel()
	runs := newEndedRuns(t)
	runs.name(t, runs.green.ID, "a")
	answer := runs.answer(t)
	hold := runs.holdAt(t, "DELETE")
	removed, answered := make(chan error, 1), make(chan error, 1)
	go func() {
		_, err := runs.repositories.RunBlobs.RemoveOverTotal(context.Background(), 0)
		removed <- err
	}()
	runs.waiting(t, 1)
	go func() { answered <- answer() }()
	runs.waiting(t, 2)

	require.NoError(t, hold.Commit(t.Context()))

	require.NoError(t, testapplication.Receive(t, removed, testapplication.AwaitDeadline, "the removal"))
	require.ErrorIs(t, testapplication.Receive(t, answered, testapplication.AwaitDeadline, "the answer"), model.ErrConflict)
}

// removals are the audit rows of removals over the total, one per transaction.
func (e endedRuns) removals(t *testing.T) (transactions int) {
	t.Helper()
	require.NoError(t, e.pool.QueryRow(t.Context(), "SELECT count(*) FROM livewire_audit WHERE mutation = 'removeRunBlobsOverTotal'").Scan(&transactions))
	return transactions
}

// files gives run that many more files of no bytes of their own.
func (e endedRuns) files(t *testing.T, run uuid.UUID, count int) {
	t.Helper()
	_, err := e.pool.Exec(t.Context(),
		"INSERT INTO run_blobs (run_id, name, sha256, bytes, executable, transient) SELECT $1, 'more' || n, sha256, bytes, false, false FROM run_blobs, generate_series(1, $2::int) AS n WHERE run_id = $1 AND name = 'own'",
		run, count)
	require.NoError(t, err)
}

// A transaction takes at most 2 000 files, a run with more alone: its runs' records are held for as
// long as their files take to delete.
func TestARemovalsTransactionIsBoundedByItsFiles(t *testing.T) {
	t.Parallel()
	runs := newEndedRuns(t)
	ids := runs.add(t, 5, time.Hour)
	for _, run := range ids[:4] {
		runs.files(t, run, 899)
	}
	runs.files(t, ids[4], 2499)

	trim, err := runs.repositories.RunBlobs.RemoveOverTotal(t.Context(), 0)

	require.NoError(t, err)
	require.Equal(t, ids, trim.Runs)
	require.EqualValues(t, 4*900+2500, trim.Files)
	require.Equal(t, 3, runs.removals(t), "two runs, two runs, the large one alone")
}

// A transaction in which a statement takes too long is taken in halves, and a run that alone still
// does is left to the next removal.
func TestASlowTransactionIsTakenInHalves(t *testing.T) {
	t.Parallel()
	runs := newEndedRuns(t)
	ids := runs.add(t, 4, time.Hour)
	blobs := runs.asServed(t)
	// each file takes 0.1 s to delete, the last run's longer than a statement may
	_, err := runs.pool.Exec(t.Context(), `
		CREATE FUNCTION slow_blobs() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_sleep(CASE WHEN OLD.run_id = '`+ids[3].String()+`' THEN 1.5 ELSE 0.1 END); RETURN OLD; END $$;
		CREATE TRIGGER slow_blobs BEFORE DELETE ON run_blobs FOR EACH ROW EXECUTE FUNCTION slow_blobs();`)
	require.NoError(t, err)

	trim, err := blobs.RemoveOverTotal(t.Context(), 0)

	require.NoError(t, err)
	require.Equal(t, ids[:3], trim.Runs)
	require.Equal(t, 2, runs.removals(t), "the first two together, then the third alone")
}

// The binaries of ended unit runs go whatever the total: while one is still there, no run's files
// go in its place.
func TestEndedRunsBinariesDoNotCountTowardsTheTotal(t *testing.T) {
	t.Parallel()
	runs := newEndedRuns(t)
	runs.add(t, 1, 2*time.Hour)
	built := runs.add(t, 1, time.Hour)[0]
	_, err := runs.pool.Exec(t.Context(), "UPDATE run_blobs SET transient = true WHERE run_id = $1", built)
	require.NoError(t, err)

	trim, err := runs.repositories.RunBlobs.RemoveOverTotal(t.Context(), 1)

	require.NoError(t, err)
	require.Empty(t, trim.Runs)
	named, _, err := runs.repositories.RunBlobs.NamedBytes(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 1, named)
}

// An empty file frees nothing: its run keeps it, however old.
func TestARunOfEmptyFilesKeepsThem(t *testing.T) {
	t.Parallel()
	runs := newEndedRuns(t)
	empty := runs.add(t, 1, 2*time.Hour)[0]
	full := runs.add(t, 1, time.Hour)[0]
	_, err := runs.pool.Exec(t.Context(), "UPDATE run_blobs SET bytes = 0 WHERE run_id = $1", empty)
	require.NoError(t, err)

	trim, err := runs.repositories.RunBlobs.RemoveOverTotal(t.Context(), 0)

	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{full}, trim.Runs)
}
