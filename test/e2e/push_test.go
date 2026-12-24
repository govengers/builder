//go:build e2e

package e2e

import (
	"context"
	"encoding/base64"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// refusedQueue is a server whose database refuses to queue a run while refuse is true, a SQL
// condition: the queue's write then fails once git was already told that the pushed ref landed.
func refusedQueue(t *testing.T, refuse string) (*builder, *apiclient.Client, *pgx.Conn) {
	t.Helper()
	database := postgres.Database(t)
	server := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.lead"})
	admin := server.client(t, adminKey)
	_, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: "builder", Image: "example.com/sandbox:1", Recipes: []api.Recipe{
		recipe("check", 60, "true"),
	}}, nil)
	require.NoError(t, err)
	session, err := pgx.Connect(t.Context(), database)
	require.NoError(t, err)
	t.Cleanup(func() { _ = session.Close(context.WithoutCancel(t.Context())) })
	_, err = session.Exec(t.Context(), `CREATE SEQUENCE queue_writes;
		CREATE FUNCTION refuse_queue() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
			IF `+refuse+` THEN RAISE EXCEPTION 'the queue is refused'; END IF; RETURN NEW; END $$;
		CREATE TRIGGER refuse_queue BEFORE UPDATE ON runs FOR EACH ROW WHEN (NEW.state = 'queued') EXECUTE FUNCTION refuse_queue()`)
	require.NoError(t, err)
	return server, admin, session
}

// requestedPush is a run that waits for its push, and the push of a snapshot to it with plain git.
func requestedPush(t *testing.T, server *builder, admin *apiclient.Client) (*api.RequestedRunItem, *testapplication.Checkout, func() (string, error)) {
	t.Helper()
	requested, err := admin.RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	checkout := testapplication.NewCheckout(t)
	checkout.Write("go.mod", "module example.com/builder\n")
	checkout.Git("add", "-A")
	checkout.Git("commit", "--quiet", "-m", "snapshot")
	authorization := "Authorization: Basic " + base64.StdEncoding.EncodeToString([]byte(requested.ID.String()+":"+*requested.PushToken))
	return requested, checkout, func() (string, error) {
		command := exec.CommandContext(t.Context(), "git", "-C", checkout.Directory, "push", server.serverURL+"/git/builder.git", "HEAD:"+requested.RefName)
		// no configuration of the host's, and the token not among the arguments
		command.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_CONFIG_NOSYSTEM=1",
			"GIT_CONFIG_COUNT=1", "GIT_CONFIG_KEY_0=http.extraHeader", "GIT_CONFIG_VALUE_0="+authorization)
		output, err := command.CombinedOutput()
		return string(output), err
	}
}

// A push whose run cannot be queued once git was told that the ref landed does not end as a
// success (B66): the answer is cut, so git fails. The ref is there all the same: the next push of
// it is refused as pushed already and takes the run in.
func TestAPushThatIsNotTakenBehindItsReportFails(t *testing.T) {
	t.Parallel()
	server, admin, session := refusedQueue(t, "true")
	requested, checkout, push := requestedPush(t, server, admin)
	landed := checkout.Git("rev-parse", "HEAD")

	said, err := push()

	require.Error(t, err, "git was told the ref landed, and the run is not queued: %s", said)
	run, err := admin.GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: requested.ID})
	require.NoError(t, err)
	require.Equal(t, api.RunStateWaiting, run.State)

	_, err = session.Exec(t.Context(), "DROP TRIGGER refuse_queue ON runs")
	require.NoError(t, err)
	// another commit for the same run: what landed first is what runs, and the refusal says so
	checkout.Write("go.mod", "module example.com/another\n")
	checkout.Git("commit", "--quiet", "--all", "--amend", "-m", "another")
	said, err = push()

	require.Error(t, err)
	require.Contains(t, said, "the commit "+landed+" is the one that runs"+model.PushAgain)
	run, err = admin.GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: requested.ID})
	require.NoError(t, err)
	require.Equal(t, landed, *run.Commit)
	_, frame := server.follow(t, requested.ID.String())
	require.Equal(t, "green", *frame.Verdict)
}

// The CLI's next try after such a push takes the run in, and it follows the run to its verdict.
func TestTheCLIFollowsARunWhosePushWasCutBehindItsReport(t *testing.T) {
	t.Parallel()
	server, _, _ := refusedQueue(t, "nextval('queue_writes') = 1") // a sequence keeps its count through the rollback
	checkout := testapplication.NewCheckout(t)
	checkout.Write("go.mod", "module example.com/builder\n")
	checkout.Git("add", "-A")
	checkout.Git("commit", "--quiet", "-m", "snapshot")

	code, stdout, stderr := server.cli(t, checkout.Directory, "run", "check")

	require.Equal(t, 0, code, "%s%s", stdout, stderr)
	require.Contains(t, stderr, "the push failed, trying again")
}

// The CLI goes on while the refusal asks for the push again: a queue that fails twice is met by
// its third try, and the run is followed to its verdict.
func TestTheCLIOutlastsAQueueThatFailsTwice(t *testing.T) {
	t.Parallel()
	server, _, _ := refusedQueue(t, "nextval('queue_writes') <= 2")
	checkout := testapplication.NewCheckout(t)
	checkout.Write("go.mod", "module example.com/builder\n")
	checkout.Git("add", "-A")
	checkout.Git("commit", "--quiet", "-m", "snapshot")

	code, stdout, stderr := server.cli(t, checkout.Directory, "run", "check")

	require.Equal(t, 0, code, "%s%s", stdout, stderr)
}

// failingCount is a server whose count of a pushed tree fails while marker exists, only once with
// a file beside it named marker + ".once": its git, as
// the server finds it, fails the walk then. The count comes before the accept, so the landed ref
// stays where a push first put it.
func failingCount(t *testing.T) (server *builder, admin *apiclient.Client, marker string) {
	t.Helper()
	real, err := exec.LookPath("git")
	require.NoError(t, err)
	directory := t.TempDir()
	marker = filepath.Join(directory, "fail")
	script := "#!/bin/sh\ncase \" $* \" in *\" cat-file --batch-command\"*) if [ -e '" + marker + "' ]; then [ -e '" + marker + ".once' ] && rm -f '" + marker + "'; exit 128; fi ;; esac\nexec '" + real + "' \"$@\"\n"
	require.NoError(t, os.WriteFile(filepath.Join(directory, "git"), []byte(script), 0o700)) //nolint:gosec // G306: a script the server runs
	server = startWith(t, launch{
		database: postgres.Database(t), data: t.TempDir(), until: "startup.lead",
		environment: []string{"PATH=" + directory + string(os.PathListSeparator) + os.Getenv("PATH")},
	})
	admin = server.client(t, adminKey)
	_, err = admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: "builder", Image: "example.com/sandbox:1", Recipes: []api.Recipe{
		recipe("check", 60, "true"),
	}}, nil)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(marker, nil, 0o600))
	return server, admin, marker
}

// A landed ref that its run was not taken with is not shown to the next push of it, so plain git
// sends its push again instead of hearing that all is there, and fails for as long as the run
// cannot be taken. (Behind a cut answer git says "Everything up-to-date" beside its error.)
func TestAPushTriedAgainNeverSucceedsWithARunThatWaits(t *testing.T) {
	t.Parallel()
	server, admin, marker := failingCount(t)
	requested, _, push := requestedPush(t, server, admin)

	for attempt := range 2 {
		said, err := push()
		require.Error(t, err, "attempt %d: %s", attempt, said)
		if attempt > 0 {
			require.Contains(t, said, "was pushed already", "it sent its push: it did not see the ref")
			require.Contains(t, said, model.PushAgain)
		}
		run, err := admin.GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: requested.ID})
		require.NoError(t, err)
		require.Equal(t, api.RunStateWaiting, run.State, "attempt %d", attempt)
	}

	require.NoError(t, os.Remove(marker))
	said, err := push()

	require.Error(t, err)
	require.Contains(t, said, "was pushed already")
	_, frame := server.follow(t, requested.ID.String())
	require.Equal(t, "green", *frame.Verdict)
}

// The CLI that does not follow says 0 only once its run no longer waits: after a count that
// failed once, by the push it tries again. (A count that goes on failing keeps it trying for its
// two minutes; plain git shows above that no try of such a push succeeds.)
func TestTheCLIWithoutAFollowEndsWellOnlyWithItsRunTaken(t *testing.T) {
	t.Parallel()
	server, admin, marker := failingCount(t)
	require.NoError(t, os.WriteFile(marker+".once", nil, 0o600))
	checkout := testapplication.NewCheckout(t)
	checkout.Write("go.mod", "module example.com/builder\n")
	checkout.Git("add", "-A")
	checkout.Git("commit", "--quiet", "-m", "snapshot")

	code, stdout, stderr := server.cli(t, checkout.Directory, "run", "--no-follow", "check")

	require.Equal(t, 0, code, "%s%s", stdout, stderr)
	require.Contains(t, stderr, "the push failed, trying again")
	runs, err := admin.GetRuns(t.Context(), apiclient.RunsListQuery{})
	require.NoError(t, err)
	require.Len(t, runs.Items, 1)
	require.NotEqual(t, api.RunStateWaiting, runs.Items[0].State)
}
