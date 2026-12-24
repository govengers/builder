package leadership

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/testdatabase"
)

// What is bound to a lock session that is given up already is over when bound answers, not soon
// after: a statement of it must not be sent. Many sessions, as a late cancel may win the race once.
func TestWhatIsBoundToAGivenUpLockSessionIsOverAtOnce(t *testing.T) {
	t.Parallel()
	for range 100 {
		session := &lockSession{}
		session.over, session.giveUp = context.WithCancel(context.Background()) //nolint:fatcontext // a session of its own each time
		session.giveUp()

		ctx, release := session.bound(t.Context())

		require.ErrorIs(t, ctx.Err(), context.Canceled)
		release()
	}
}

// A report session that is given up has its work cut at once, not at the work's own bound, and
// connects anew for the next.
func TestAGivenUpReportSessionIsCutUnderItsWork(t *testing.T) {
	t.Parallel()
	before, after := time.Unix(1, 0), time.Unix(2, 0)
	connects := 0
	session, err := newReporter(testdatabase.NewRestartable(t).URL(), "builder-test", time.Second,
		func(context.Context, *pgx.Conn) (time.Time, error) {
			connects++
			return before, nil
		})
	require.NoError(t, err)
	t.Cleanup(session.close)
	working, ended := make(chan struct{}), make(chan error, 1)
	go func() {
		ended <- session.run(t.Context(), time.Minute, func(ctx context.Context, connection *pgx.Conn) error {
			close(working)
			_, err := connection.Exec(ctx, "SELECT pg_sleep(60)")
			return err
		})
	}()
	<-working
	require.False(t, session.giveUpUnless(before), "the instance it is on")

	require.True(t, session.giveUpUnless(after))

	select {
	case err := <-ended:
		require.Error(t, err)
	case <-time.After(20 * time.Second): //nolint:forbidigo // that the work is cut has no other bound
		t.Fatal("the work was not cut")
	}
	require.NoError(t, session.run(t.Context(), time.Minute, func(context.Context, *pgx.Conn) error { return nil }))
	require.Equal(t, 2, connects)
}
