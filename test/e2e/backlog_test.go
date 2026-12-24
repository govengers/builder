//go:build e2e

package e2e

import (
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// backlog is what waits for the agent when a fault comes: a second held command takes the other
// slot, and one more run, pushed with a tree of its own, waits for a slot. Whoever leads after
// the fault has to run it on that tree.
type backlog struct {
	other    heldCommand
	running  string
	followed *following
	queued   string
	copied   string // what a former leader held of the second run's log
}

// queuedContent is what only the waiting run's tree holds, which its command prints.
const queuedContent = "queued before the fault\n"

func newBacklog(t *testing.T) *backlog {
	t.Helper()
	return &backlog{other: held(t, 0)}
}

// recipes are what the backlog's runs execute.
func (b *backlog) recipes() []api.Recipe {
	return []api.Recipe{b.other.recipe("other"), recipe("queued", 60, "cat", "queued.txt")}
}

func (b *backlog) fill(t *testing.T, installed *installation) {
	t.Helper()
	b.running = installed.front.submit(t, installed.admin, "other").ID.String()
	b.followed = installed.follow(t, b.running, heldMarker)
	b.followed.awaitMarker(t)

	requested, err := installed.admin.RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "queued"}, nil)
	require.NoError(t, err)
	caller := testapplication.NewCheckout(t)
	caller.Write("queued.txt", queuedContent)
	output, err := caller.Push(installed.front.serverURL+"/git/builder.git", requested.ID.String(), *requested.PushToken,
		caller.Snapshot()+":"+requested.RefName)
	require.NoError(t, err, output)
	stored, err := installed.admin.GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: uuid.MustParse(requested.ID.String())})
	require.NoError(t, err)
	require.Equal(t, api.RunState("queued"), stored.State, "both slots are taken")
	b.queued = requested.ID.String()
}

// release lets the second held command go.
func (b *backlog) release(t *testing.T) {
	t.Helper()
	b.other.release(t)
}

// requireRun fails unless the second held run ends as the first one does and the waiting run ran
// on its own tree.
func (b *backlog) requireRun(t *testing.T, installed *installation) {
	t.Helper()
	log, ended := b.followed.ended(t)
	b.other.requireOutput(t, log)
	require.True(t, strings.HasPrefix(log, b.copied), "the former leader's copy of the log:\n%s", b.copied)
	installed.requireVerdict(t, b.running, ended, log, 0)
	log, ended = installed.follow(t, b.queued, "").ended(t)
	installed.requireVerdict(t, b.queued, ended, log, 0)
	require.Equal(t, queuedContent, log)
}
