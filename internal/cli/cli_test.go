package cli_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire/client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/cli"
	"github.com/govengers/builder/internal/follow"
	"github.com/govengers/builder/internal/netfail"
	"github.com/govengers/builder/internal/patience"
	"github.com/govengers/builder/internal/push"
	"github.com/govengers/builder/internal/snapshot"
	"github.com/govengers/builder/pkg/api"
)

const (
	runID     = "0195f2a4-7c1e-7b8a-9d3f-2a1b3c4d5e6f"
	pushToken = "push-token"
	// sourceRunID is the run that answered runID from the record, when the harness says so.
	sourceRunID = "0195f2a3-0000-7000-8000-000000000001"
	commit      = "1111111111111111111111111111111111111111"
	tree        = "2222222222222222222222222222222222222222"
)

func TestRunSnapshotsPushesAndFollowsToGreen(t *testing.T) {
	harness := newHarness(t)

	exit := harness.run("run", "check")

	require.Equal(t, cli.ExitGreen, exit)
	require.Equal(t, []cli.RunRequest{{Project: "project", Recipe: "check"}}, harness.api.requests)
	require.NotEqual(t, uuid.Nil, harness.api.requestIDs[0], "a run's request carries its id (B131)")
	require.Equal(t, []bool{true}, harness.api.awaited, "the request is told of a server away and finishes its attempts")
	require.Equal(t, []push.Target{{ServerURL: "https://builder.example.com", Project: "project", RunID: runID, PushToken: pushToken}}, harness.pushes)
	require.Equal(t, commit, harness.pushedCommit)
	require.Equal(t, "compiling\nok\n", harness.stdout.String(), "standard output is the log alone")
	summary := lastLine(harness.stderr.String())
	require.Contains(t, summary, "green  exit 0  run "+runID)
	for _, stage := range []string{"snapshot ", "push ", "queue 2s", "run 1m0s", "total "} {
		require.Contains(t, summary, stage)
	}
	require.Equal(t, []string{"Bearer"}, harness.connections, "the API and the follower get the same connection")
}

func TestRunExitsWithTheVerdict(t *testing.T) {
	testCases := []struct {
		name string
		end  follow.End
		want cli.ExitCode
	}{
		{name: "green", end: follow.End{State: "finished", Verdict: "green", ExitCode: new(0)}, want: cli.ExitGreen},
		{name: "red", end: follow.End{State: "finished", Verdict: "red", ExitCode: new(1)}, want: cli.ExitRed},
		{name: "timed out", end: follow.End{State: "finished", Verdict: "red", TimedOut: true}, want: cli.ExitTimedOut},
		{name: "errored", end: follow.End{State: "finished", Verdict: "errored"}, want: cli.ExitErrored},
		{name: "cancelled", end: follow.End{State: "cancelled"}, want: cli.ExitCancelled},
		{name: "a verdict this CLI does not know", end: follow.End{State: "finished", Verdict: "purple"}, want: cli.ExitFailure},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			harness := newHarness(t)
			harness.follower.end = testCase.end

			require.Equal(t, testCase.want, harness.run("run", "check"))
		})
	}
}

func TestRunWritesJSONEvents(t *testing.T) {
	harness := newHarness(t)
	harness.follower.log = "first line\nsecond line\nno line break"
	harness.follower.reconnectAt = 11

	exit := harness.run("run", "check", "--json")

	require.Equal(t, cli.ExitGreen, exit)
	events := decodeEvents(t, harness.stdout.String())
	kinds := make([]string, 0, len(events))
	for _, event := range events {
		kinds = append(kinds, event["event"].(string))
	}
	require.Equal(t, []string{"snapshot", "requested", "pushed", "following", "following", "log", "log", "log", "end"}, kinds)
	require.Equal(t, commit, events[0]["commit"])
	require.Equal(t, "refs/runs/"+runID, events[2]["ref"])
	require.Equal(t, map[string]any{"event": "following", "run": runID, "offset": 0.0, "attempt": 1.0}, events[3], "the log stream connected")
	require.Equal(t, map[string]any{"event": "following", "run": runID, "offset": 11.0, "attempt": 2.0}, events[4], "and again after a drop, from the offset reached")
	require.Equal(t, "no line break", events[7]["text"])
	end := events[8]
	require.Equal(t, "green", end["verdict"])
	require.InDelta(t, 0, end["exit"], 0)
	require.InDelta(t, 2000, end["durationsMs"].(map[string]any)["queue"], 0)
	require.Empty(t, harness.stderr.String())
}

func TestRunSaysOnStandardErrorWhenTheLogStreamConnects(t *testing.T) {
	harness := newHarness(t)
	harness.follower.log = "the log\n"
	harness.follower.reconnectAt = 8

	require.Equal(t, cli.ExitGreen, harness.run("run", "check"))
	require.Equal(t, "the log\n", harness.stdout.String(), "standard output holds the log alone")
	require.Contains(t, harness.stderr.String(), "following run "+runID+"\n")
	require.Contains(t, harness.stderr.String(), "following run "+runID+" again from byte 8 (attempt 2)\n")
}

func TestRunWithARefPushesNothing(t *testing.T) {
	harness := newHarness(t)

	exit := harness.run("run", "check", "--ref", commit)

	require.Equal(t, cli.ExitGreen, exit)
	require.Equal(t, []cli.RunRequest{{Project: "project", Recipe: "check", Ref: commit}}, harness.api.requests)
	require.Zero(t, harness.snapshots)
	require.Empty(t, harness.pushes)
}

func TestRunResolvesARefInTheRepository(t *testing.T) {
	harness := newHarness(t)
	head := commitInRepository(t, harness.options.WorkingDirectory)

	exit := harness.run("run", "check", "--ref", "HEAD")

	require.Equal(t, cli.ExitGreen, exit)
	require.Equal(t, head, harness.api.requests[0].Ref)
}

func TestRunRefusesAnUnknownRef(t *testing.T) {
	harness := newHarness(t)

	exit := harness.run("run", "check", "--ref", "not-a-commit")

	require.Equal(t, cli.ExitFailure, exit)
	require.Contains(t, harness.stderr.String(), "--ref not-a-commit is neither a commit")
	require.Empty(t, harness.api.requests)
}

func TestRunCancelsTheRunWhenTheSnapshotOrPushFails(t *testing.T) {
	testCases := []struct {
		name    string
		prepare func(harness *harness)
		want    string
	}{
		{name: "snapshot", prepare: func(harness *harness) { harness.snapshotError = snapshot.ErrSubmodule }, want: "submodule"},
		{name: "push refused before any pack", prepare: func(harness *harness) {
			harness.pushError = fmt.Errorf("%w: authentication failed", push.ErrNotSent)
		}, want: "authentication failed"},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			harness := newHarness(t)
			testCase.prepare(harness)

			exit := harness.run("run", "check")

			require.Equal(t, cli.ExitFailure, exit)
			require.Equal(t, []string{runID}, harness.api.cancels)
			require.Contains(t, harness.stderr.String(), testCase.want)
			require.Contains(t, harness.stderr.String(), "run "+runID+" was cancelled")
			require.False(t, harness.follower.called)
		})
	}
}

func TestRunCancelsTheRunWhenInterruptedBeforeThePushEnds(t *testing.T) {
	harness := newHarness(t)
	harness.interruptPush = true

	exit := harness.run("run", "check", "--json")

	require.Equal(t, cli.ExitCancelled, exit)
	require.Equal(t, []string{runID}, harness.api.cancels, "a run without its push can never start")
	events := decodeEvents(t, harness.stdout.String())
	require.Equal(t, "cancelled", events[len(events)-1]["event"])
}

func TestRunFollowsAPushWhoseAnswerWasLost(t *testing.T) {
	harness := newHarness(t)
	harness.pushError = errors.New("git push: exit status 1: ! [remote rejected] (the ref exists)")
	harness.api.run.Tree = tree // the server holds the snapshot's tree: the first attempt arrived

	exit := harness.run("run", "check")

	require.Equal(t, cli.ExitGreen, exit)
	require.Empty(t, harness.api.cancels)
	require.True(t, harness.follower.called)
}

func TestRunLeavesARunWithAnotherTreeAlone(t *testing.T) {
	harness := newHarness(t)
	harness.pushError = errors.New("push refused")
	harness.api.run.Tree = "3333333333333333333333333333333333333333"

	require.Equal(t, cli.ExitFailure, harness.run("run", "check"))
	require.Empty(t, harness.api.cancels)
	require.Contains(t, harness.stderr.String(), "follow it with builder log "+runID)
}

func TestRunLeavesTheRunAloneWhenItCannotBeRead(t *testing.T) {
	harness := newHarness(t)
	harness.pushError = errors.New("the connection was reset")
	harness.api.runErrors = 100

	exit := harness.run("run", "check")

	require.Equal(t, cli.ExitFailure, exit)
	require.Empty(t, harness.api.cancels, "the server may have accepted the push")
	require.Equal(t, 1, harness.api.reads, "one read, no loop")
	require.Contains(t, harness.stderr.String(), "follow it with builder log "+runID)
}

func TestRunLeavesAWaitingRunAloneAfterAPackMayHaveGone(t *testing.T) {
	harness := newHarness(t)
	harness.pushError = errors.New("RPC failed; HTTP 502")
	harness.api.waitingReads = 100 // the server may not have reconciled the push yet

	exit := harness.run("run", "check")

	require.Equal(t, cli.ExitFailure, exit)
	require.Empty(t, harness.api.cancels, "the server's own deadline ends a run that never got its push")
	require.Equal(t, 1, harness.api.reads)
	require.Contains(t, harness.stderr.String(), "follow it with builder log "+runID)
}

// A push the server's object collection refused, which git may report only as a broken
// connection, is tried again once the window ended when that lies within the push's budget
// (design B117).
func TestRunPushesAgainAfterAWindowWithinItsBudget(t *testing.T) {
	harness := newHarness(t)
	harness.pushErrors = []error{errors.New("send-pack: unexpected disconnect while reading sideband packet")}
	harness.api.waitingReads = 1
	harness.api.maintenanceUntil = new(time.Now().Add(200 * time.Millisecond))

	exit := harness.run("run", "check")

	require.Equal(t, cli.ExitGreen, exit)
	require.Len(t, harness.pushes, 2, "pushed again after the window")
	require.Empty(t, harness.api.cancels)
	require.Contains(t, harness.stderr.String(), "under maintenance until")
}

// Between two attempts of a push the run is read: one that left waiting, whether its push
// landed or someone cancelled it, is not pushed again; one that still waits, or cannot be read
// while the server is away, is.
func TestRunSaysAPushIsSettledOnceItsRunLeftWaiting(t *testing.T) {
	harness := newHarness(t)
	require.Equal(t, cli.ExitGreen, harness.run("run", "check"))

	for _, testCase := range []struct {
		state   cli.RunState
		away    int
		settled bool
	}{
		{state: cli.RunStateWaiting},
		{state: cli.RunStateQueued, away: 1},
		{state: cli.RunStateQueued, settled: true},
		{state: cli.RunStateRunning, settled: true},
		{state: cli.RunStateCancelled, settled: true},
	} {
		harness.api.run.State, harness.api.runErrors = testCase.state, testCase.away

		require.Equal(t, testCase.settled, harness.settled(t.Context()), "state %s, reads away %d", testCase.state, testCase.away)
	}
}

// A window that ends past the push's budget stops the CLI at once with exit code 5, naming the
// time, and leaves the run, which the server ends errored (design B117).
func TestRunStopsWithExitFiveWhenAWindowOutlastsItsBudget(t *testing.T) {
	harness := newHarness(t)
	harness.pushErrors = []error{errors.New("RPC failed; HTTP 503")}
	harness.api.waitingReads = 1
	until := time.Now().Add(time.Hour)
	harness.api.maintenanceUntil = &until

	exit := harness.run("run", "check")

	require.Equal(t, cli.ExitMaintenance, exit)
	require.Len(t, harness.pushes, 1, "never retried blindly")
	require.Empty(t, harness.api.cancels)
	require.Contains(t, harness.stderr.String(), "under maintenance until "+until.Local().Format(time.RFC3339)+" at the latest")
}

// A window's end recorded before the push began is no refusal of that push: its failure stays
// ambiguous (design B66, B117).
func TestRunTakesAnOldWindowForNoRefusal(t *testing.T) {
	harness := newHarness(t)
	harness.pushErrors = []error{errors.New("the connection was reset")}
	harness.api.waitingReads = 1
	harness.api.maintenanceUntil = new(time.Now().Add(-time.Minute))

	require.Equal(t, cli.ExitFailure, harness.run("run", "check"))
	require.Len(t, harness.pushes, 1)
	require.Contains(t, harness.stderr.String(), "follow it with builder log "+runID)
}

// A push refused for its token met a token a later attempt of the run's request replaced: the
// CLI asks for the run once more under the same request id and pushes with the token that
// answer carries (B131).
func TestRunAsksAgainWhenItsPushTokenWasReplaced(t *testing.T) {
	harness := newHarness(t)
	harness.api.tokens = []string{pushToken, "replaced-token"}
	harness.pushErrors = []error{fmt.Errorf("%w: git push: exit status 128", push.ErrTokenRefused)}

	exit := harness.run("run", "check")

	require.Equal(t, cli.ExitGreen, exit)
	require.Len(t, harness.api.requests, 2, "asked once more")
	require.Equal(t, harness.api.requestIDs[0], harness.api.requestIDs[1], "under the same request id")
	again := harness.api.requests[0]
	again.Alone = true // no second request beside it, which would replace the new token
	require.Equal(t, again, harness.api.requests[1], "for the same run")
	require.Equal(t, []string{pushToken, "replaced-token"}, pushTokens(harness.pushes), "then pushed with the new token")
	require.Empty(t, harness.api.cancels)
}

// The CLI asks again only once, and not when the repeat no longer answers a token: a push
// refused twice, or a run no longer waiting, goes the way of every failed push.
func TestRunAsksAgainForItsPushTokenOnlyOnce(t *testing.T) {
	refused := fmt.Errorf("%w: %w", push.ErrNotSent, push.ErrTokenRefused)
	testCases := []struct {
		name          string
		tokens        []string
		repeatedRunID string
		pushErrors    []error
		wantTokens    []string
	}{
		{name: "refused again", tokens: []string{pushToken, "replaced-token", "third-token"}, pushErrors: []error{refused, refused}, wantTokens: []string{pushToken, "replaced-token"}},
		{name: "no longer waiting", tokens: []string{pushToken, ""}, pushErrors: []error{refused}, wantTokens: []string{pushToken}},
		{name: "another run", tokens: []string{pushToken, "other-token"}, repeatedRunID: sourceRunID, pushErrors: []error{refused}, wantTokens: []string{pushToken}},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			harness := newHarness(t)
			harness.api.tokens = testCase.tokens
			harness.api.repeatedRunID = testCase.repeatedRunID
			harness.pushErrors = testCase.pushErrors

			require.Equal(t, cli.ExitFailure, harness.run("run", "check"))
			require.Len(t, harness.api.requests, 2)
			require.Equal(t, testCase.wantTokens, pushTokens(harness.pushes))
			require.Equal(t, []string{runID}, harness.api.cancels, "no pack was sent: the run is cancelled")
		})
	}
}

func pushTokens(targets []push.Target) []string {
	tokens := make([]string, 0, len(targets))
	for _, target := range targets {
		tokens = append(tokens, target.PushToken)
	}
	return tokens
}

// A run's request that failed is said once on standard error, also with --json, so a server
// that is away is no silence, and so is the answer that follows.
func TestRunSaysThatItsRequestFailedAndGotThrough(t *testing.T) {
	for _, arguments := range [][]string{{"run", "check"}, {"run", "check", "--json"}} {
		harness := newHarness(t)
		harness.api.requestFailure = errors.New("connection refused")

		require.Equal(t, cli.ExitGreen, harness.run(arguments...))
		require.Contains(t, harness.stderr.String(), "the request of the run failed, trying again for up to 5m0s: connection refused")
		require.Contains(t, harness.stderr.String(), "the server is back")
		require.NotContains(t, harness.stdout.String(), "trying again")
	}
}

// A snapshot that fails ends the request's wait for a server that is away, and is the error.
func TestRunStopsWaitingForTheServerOnceItsSnapshotFailed(t *testing.T) {
	harness := newHarness(t)
	harness.options.TakeSnapshot = func(context.Context, string) (snapshot.Snapshot, error) {
		return snapshot.Snapshot{}, errors.New("no working tree")
	}
	harness.api.onRequest = func(ctx context.Context) { <-ctx.Done() }

	exit := harness.run("run", "check")

	require.Equal(t, cli.ExitFailure, exit)
	require.Contains(t, harness.stderr.String(), "no working tree")
}

func TestRunWithoutFollowStopsAfterThePush(t *testing.T) {
	harness := newHarness(t)

	exit := harness.run("run", "check", "--no-follow")

	require.Equal(t, cli.ExitGreen, exit)
	require.Len(t, harness.pushes, 1)
	require.False(t, harness.follower.called)
	require.Contains(t, harness.stderr.String(), "builder log "+runID)
}

func TestRunDetachesOnInterrupt(t *testing.T) {
	harness := newHarness(t)
	harness.follower.interrupt = true

	exit := harness.run("run", "check")

	require.Equal(t, cli.ExitFailure, exit)
	require.Empty(t, harness.api.cancels, "the run goes on")
	require.Contains(t, harness.stderr.String(), "Follow it again with: builder log "+runID)
}

// An interrupt that is not to cancel ends a run with --ref and without the follow as it ends every
// other: the run is named and goes on, and the exit code is not that of success (B63).
func TestRunDetachesWithoutSuccessWhenInterruptedDuringTheRequestOfARef(t *testing.T) {
	harness := newHarness(t)
	harness.api.onRequest = func(context.Context) { harness.interrupt() }

	exit := harness.run("run", "check", "--ref", refCommit, "--no-follow")

	require.Equal(t, cli.ExitFailure, exit, harness.stderr.String())
	require.Empty(t, harness.api.cancels)
	require.Contains(t, harness.stderr.String(), "builder log "+runID)
}

// The snapshot failed and the search for the run the request may have made came to nothing: both
// are said.
func TestRunSaysThatARunMayBeLeftAlsoWhenItsSnapshotFailed(t *testing.T) {
	harness := newHarness(t)
	harness.snapshotError = errors.New("no working tree")
	testServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusBadGateway)
	}))
	t.Cleanup(testServer.Close)
	harness.options.NewAPI = func(connection cli.Connection) (cli.API, error) {
		harness.connection = connection
		return cli.NewAPIClient(&cli.APIClientOptions{ServerURL: testServer.URL, APIKey: "key", Recovery: 200 * time.Millisecond})
	}

	exit := harness.run("run", "check")

	require.Equal(t, cli.ExitFailure, exit)
	require.Contains(t, harness.stderr.String(), "no working tree")
	require.Contains(t, harness.stderr.String(), "a run may have been made")
}

func TestRunCancelsOnInterruptWhenAsked(t *testing.T) {
	harness := newHarness(t)
	harness.follower.interrupt = true

	exit := harness.run("run", "check", "--cancel-on-interrupt", "--json")

	require.Equal(t, cli.ExitCancelled, exit)
	require.Equal(t, []string{runID}, harness.api.cancels)
	events := decodeEvents(t, harness.stdout.String())
	require.Equal(t, "cancelled", events[len(events)-1]["event"])
}

func TestRunReportsAFollowThatGaveUp(t *testing.T) {
	harness := newHarness(t)
	harness.follower.err = errors.New("gave up after 6 attempts")

	exit := harness.run("run", "check")

	require.Equal(t, cli.ExitFailure, exit)
	require.Contains(t, harness.stderr.String(), "gave up after 6 attempts; follow it again with: builder log "+runID)
}

func TestRunNeedsItsSettings(t *testing.T) {
	testCases := []struct {
		name      string
		arguments []string
		unset     string
		want      string
	}{
		{name: "no recipe", arguments: []string{"run"}, want: "run takes exactly one argument, the recipe"},
		{name: "no server", arguments: []string{"run", "check"}, unset: "BUILDER_URL", want: "no server URL"},
		{name: "no key", arguments: []string{"run", "check"}, unset: "BUILDER_API_KEY", want: "no API key"},
		{name: "no project", arguments: []string{"run", "check"}, unset: "BUILDER_PROJECT", want: "no project"},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			harness := newHarness(t)
			delete(harness.options.Environment, testCase.unset)

			exit := harness.run(testCase.arguments...)

			require.Equal(t, cli.ExitFailure, exit)
			require.Contains(t, harness.stderr.String(), testCase.want)
			require.Empty(t, harness.api.requests)
		})
	}
}

func TestSettingsComeFromFlagsEnvironmentAndFiles(t *testing.T) {
	harness := newHarness(t)
	delete(harness.options.Environment, "BUILDER_PROJECT")
	delete(harness.options.Environment, "BUILDER_URL")
	delete(harness.options.Environment, "BUILDER_API_KEY")
	configuration := filepath.Join(harness.options.HomeDirectory, "configuration")
	harness.options.Environment["XDG_CONFIG_HOME"] = configuration
	writeFile(t, filepath.Join(configuration, "builder", "config.toml"), "url = \"https://user.example.com\"\napi_key = \"user-key\"\nproject = \"user-project\"\n")
	writeFile(t, filepath.Join(harness.options.WorkingDirectory, ".builder.toml"), "project = \"repository-project\"\n")
	nested := filepath.Join(harness.options.WorkingDirectory, "nested")
	require.NoError(t, os.MkdirAll(nested, 0o750))
	harness.options.WorkingDirectory = nested

	require.Equal(t, cli.ExitGreen, harness.run("run", "check"))
	require.Equal(t, "repository-project", harness.api.requests[0].Project, "the repository file beats the user's file")
	connection := harness.connection
	connection.Trust = nil // TestAVerbsConnectionsShareTheirTrust
	require.Equal(t, cli.Connection{ServerURL: "https://user.example.com", APIKey: "user-key"}, connection)

	harness.options.Environment["BUILDER_PROJECT"] = "environment-project"
	require.Equal(t, cli.ExitGreen, harness.run("run", "check"))
	require.Equal(t, "environment-project", harness.api.requests[1].Project, "the environment beats the files")

	require.Equal(t, cli.ExitGreen, harness.run("run", "check", "--project", "flag-project", "--url", "https://flag.example.com"))
	require.Equal(t, "flag-project", harness.api.requests[2].Project, "a flag beats everything")
	require.Equal(t, "https://flag.example.com", harness.connection.ServerURL)
}

// A password in the server's URL is of no use beside the API key and is dropped before anything
// takes the URL; a query or a fragment no path can follow. No message says either.
func TestTheServerURLCarriesNoSecretFurther(t *testing.T) {
	harness := newHarness(t)
	harness.options.Environment["BUILDER_URL"] = "https://user:secret@builder.example.com/base"

	require.Equal(t, cli.ExitGreen, harness.run("run", "check"))
	require.Equal(t, "https://builder.example.com/base", harness.connection.ServerURL)
	require.Equal(t, "https://builder.example.com/base", harness.pushes[0].ServerURL)

	for _, unusable := range []string{"https://builder.example.com/?token=secret", "https://builder.example.com/#secret"} {
		harness.options.Environment["BUILDER_URL"] = unusable

		require.Equal(t, cli.ExitFailure, harness.run("run", "check"), unusable)
		require.Contains(t, harness.stderr.String(), "no query and no fragment")
		require.NotContains(t, harness.stderr.String(), "secret")
	}
}

func TestSettingsRefuseAKeyInTheRepositoryFile(t *testing.T) {
	harness := newHarness(t)
	writeFile(t, filepath.Join(harness.options.WorkingDirectory, ".builder.toml"), "project = \"p\"\napi_key = \"committed\"\n")

	exit := harness.run("runs")

	require.Equal(t, cli.ExitFailure, exit)
	require.Contains(t, harness.stderr.String(), "the API key never lives in the repository")
}

func TestSettingsRefuseAnUnknownKey(t *testing.T) {
	harness := newHarness(t)
	writeFile(t, filepath.Join(harness.options.WorkingDirectory, ".builder.toml"), "projekt = \"p\"\n")

	require.Equal(t, cli.ExitFailure, harness.run("runs"))
	require.Contains(t, harness.stderr.String(), "projekt")
}

func TestLogFollowsFromTheOffsetAndExitsWithTheVerdict(t *testing.T) {
	harness := newHarness(t)
	harness.follower.end = follow.End{State: "finished", Verdict: "red", ExitCode: new(2)}

	exit := harness.run("log", runID, "--offset", "42")

	require.Equal(t, cli.ExitRed, exit)
	require.Equal(t, int64(42), harness.follower.offset)
	require.Equal(t, "compiling\nok\n", harness.stdout.String())
	require.Contains(t, harness.stderr.String(), "red  exit 2  run "+runID)
	require.Contains(t, harness.stderr.String(), "total 1m2s", "the run's own total, request to finish")
}

// A red by timeout reads "timed out" and exits 6, in text and as JSON (B132).
func TestARunThatTimedOutSaysSo(t *testing.T) {
	end := follow.End{State: "finished", Verdict: "red", TimedOut: true}
	text := newHarness(t)
	text.follower.end = end

	require.Equal(t, cli.ExitTimedOut, text.run("log", runID))
	require.Contains(t, text.stderr.String(), "timed out  run "+runID)

	encoded := newHarness(t)
	encoded.follower.end = end

	require.Equal(t, cli.ExitTimedOut, encoded.run("log", runID, "--json"))
	events := decodeEvents(t, encoded.stdout.String())
	last := events[len(events)-1]
	require.Equal(t, "red", last["verdict"])
	require.Equal(t, true, last["timedOut"])
	require.InDelta(t, 6, last["exit"], 0)
}

// answered makes the harness's run one answered from the record by sourceRunID (design B74).
func (h *harness) answered() {
	h.api.run.StartedAt, h.api.run.Replayed, h.api.run.SourceRun, h.api.run.SavedSeconds = nil, true, sourceRunID, new(83)
	h.api.run.Summary = "answered from run " + sourceRunID + ", green 3 min ago"
	h.follower.log = "[builder] answered from run " + sourceRunID + "\n"
}

func TestRunPrintsWhereAnAnsweredVerdictComesFrom(t *testing.T) {
	harness := newHarness(t)
	harness.answered()

	exit := harness.run("run", "check")

	require.Equal(t, cli.ExitGreen, exit)
	summary := lastLine(harness.stderr.String())
	require.Contains(t, summary, "green  exit 0  run "+runID)
	require.Contains(t, summary, "saved 1m23s  answered from run "+sourceRunID+", green 3 min ago")
	require.NotContains(t, summary, "  run 1m", "an answered run did not run")
}

func TestRunWritesWhereAnAnsweredVerdictComesFromAsJSON(t *testing.T) {
	harness := newHarness(t)
	harness.answered()

	require.Equal(t, cli.ExitGreen, harness.run("run", "check", "--json"))

	events := decodeEvents(t, harness.stdout.String())
	end := events[len(events)-1]
	require.Equal(t, "end", end["event"])
	require.Equal(t, true, end["replayed"])
	require.Equal(t, sourceRunID, end["sourceRun"])
	require.InDelta(t, 83, end["savedSeconds"], 0)
}

func TestAnExecutedRunCarriesNoSourceInItsJSON(t *testing.T) {
	harness := newHarness(t)

	require.Equal(t, cli.ExitGreen, harness.run("run", "check", "--json"))

	events := decodeEvents(t, harness.stdout.String())
	end := events[len(events)-1]
	require.Equal(t, false, end["replayed"])
	require.Nil(t, end["sourceRun"])
	require.Nil(t, end["savedSeconds"])
}

func TestRunFreshAsksForAnExecution(t *testing.T) {
	harness := newHarness(t)

	require.Equal(t, cli.ExitGreen, harness.run("run", "check", "--fresh"))
	require.Equal(t, cli.ExitGreen, harness.run("run", "check", "--fresh", "--ref", commit))

	require.Equal(t, []cli.RunRequest{
		{Project: "project", Recipe: "check", Fresh: true},
		{Project: "project", Recipe: "check", Ref: commit, Fresh: true},
	}, harness.api.requests)
}

func TestLogSourceFollowsTheRunThatAnswered(t *testing.T) {
	harness := newHarness(t)
	harness.answered()

	require.Equal(t, cli.ExitGreen, harness.run("log", "--source", runID))

	require.Equal(t, sourceRunID, harness.follower.followed)
}

func TestLogSourceRefusesARunThatExecuted(t *testing.T) {
	harness := newHarness(t)

	require.Equal(t, cli.ExitFailure, harness.run("log", "--source", runID))

	require.False(t, harness.follower.called)
	require.Contains(t, harness.stderr.String(), "run "+runID+" was not answered from the record")
}

func TestLogTriesItsLookupsWhileTheServerIsAway(t *testing.T) {
	away := []error{
		&client.Error{Status: http.StatusServiceUnavailable},
		&url.Error{Op: "Get", URL: "https://builder.example.com", Err: errors.New("connection refused")},
		fmt.Errorf("livewire: GET /runs/{id}: the response was cut off: %w", &netfail.InterruptedError{Cause: io.ErrUnexpectedEOF}),
		fmt.Errorf("livewire: GET /runs/{id}: the response was cut off: %w", context.DeadlineExceeded),
	}
	for _, flags := range [][]string{{"--source"}, {"--part", "unit"}} {
		harness := newHarness(t)
		harness.api.lookupErrors = slices.Clone(away)
		harness.options.Lookups = patience.Limits{InitialBackoff: time.Millisecond}

		harness.run(append([]string{"log", runID}, flags...)...)

		stderr := harness.stderr.String()
		require.Equal(t, 1, strings.Count(stderr, "lost the server while following run "+runID), stderr)
		require.Equal(t, 1, strings.Count(stderr, "the server is back"), stderr)
	}
}

// Over HTTP/2 a proxy resets the stream of an answer it cannot finish; that answer is read again.
func TestLogTriesALookupAgainWhoseHTTP2AnswerWasReset(t *testing.T) {
	for _, flags := range [][]string{{"--source"}, {"--part", "unit"}} {
		var requests, overHTTP2 atomic.Int32
		server := httptest.NewUnstartedServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			if request.ProtoMajor == 2 {
				overHTTP2.Add(1)
			}
			if requests.Add(1) > 1 {
				http.NotFound(writer, request) // final: the lookup ends here
				return
			}
			_, _ = io.WriteString(writer, `{"`)
			assert.NoError(t, http.NewResponseController(writer).Flush())
			panic(http.ErrAbortHandler) // resets the stream
		}))
		server.EnableHTTP2 = true
		server.StartTLS()
		t.Cleanup(server.Close)
		harness := newHarness(t)
		harness.options.NewAPI = func(cli.Connection) (cli.API, error) {
			return cli.NewAPIClient(&cli.APIClientOptions{ServerURL: server.URL, APIKey: "key", Transport: server.Client().Transport})
		}
		harness.options.NewFollower = func(cli.Connection) (cli.LogFollower, error) { return harness.follower, nil }
		harness.options.Lookups = patience.Limits{InitialBackoff: time.Millisecond}

		require.Equal(t, cli.ExitFailure, harness.run(append([]string{"log", runID}, flags...)...))

		require.Equal(t, int32(2), requests.Load(), harness.stderr.String())
		require.Equal(t, int32(2), overHTTP2.Load())
		require.Contains(t, harness.stderr.String(), "lost the server while following run "+runID)
	}
}

func TestLogEndsALookupAtAnAnswerThatDoesNotDecode(t *testing.T) {
	harness := newHarness(t)
	harness.api.lookupErrors = []error{fmt.Errorf("the response does not decode: %w", &json.SyntaxError{}), errors.New("read again")}

	require.Equal(t, cli.ExitFailure, harness.run("log", "--source", runID))

	require.Len(t, harness.api.lookupErrors, 1, "one read")
}

func TestLogEndsALookupAtARefusal(t *testing.T) {
	for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound} {
		harness := newHarness(t)
		harness.api.lookupErrors = []error{&client.Error{Status: status}, errors.New("read again")}

		require.Equal(t, cli.ExitFailure, harness.run("log", "--source", runID))

		require.Len(t, harness.api.lookupErrors, 1, "one read")
	}
}

func TestLogGivesUpALookupWithTheCommandToRepeat(t *testing.T) {
	harness := newHarness(t)
	harness.api.lookupErrors = slices.Repeat([]error{&client.Error{Status: http.StatusBadGateway}}, 1000)
	harness.options.Lookups = patience.Limits{Patience: 50 * time.Millisecond, InitialBackoff: 10 * time.Millisecond}

	require.Equal(t, cli.ExitFailure, harness.run("log", "--part", "unit", "--source", runID))

	require.Contains(t, harness.stderr.String(), "no progress from the server for 50ms")
	require.Contains(t, harness.stderr.String(), "follow it again with: builder log "+runID+" --part unit --source")
}

func TestLogDetachesOnInterrupt(t *testing.T) {
	harness := newHarness(t)
	harness.follower.interrupt = true

	require.Equal(t, cli.ExitFailure, harness.run("log", runID, "--json"))
	events := decodeEvents(t, harness.stdout.String())
	require.Equal(t, map[string]any{"event": "detached", "run": runID, "reattach": "builder log " + runID}, events[len(events)-1])
	require.Contains(t, harness.stderr.String(), "Follow it again with: builder log "+runID, "an exit 4 says why on standard error, --json too")
}

func TestAnEndWithoutAVerdictSaysWhyOnStandardErrorWithJSON(t *testing.T) {
	harness := newHarness(t)
	harness.follower.end = follow.End{State: "finished"}

	require.Equal(t, cli.ExitFailure, harness.run("log", runID, "--json"))
	events := decodeEvents(t, harness.stdout.String())
	require.Equal(t, "end", events[len(events)-1]["event"])
	require.Contains(t, harness.stderr.String(), "finished", "the summary of the end that gave no verdict")
}

func TestLogOfAPrunedRunSaysSoAndExitsFour(t *testing.T) {
	harness := newHarness(t)
	harness.follower.log = ""
	harness.follower.err = fmt.Errorf("%w: the log was pruned: the run ended longer ago than the retention", follow.ErrRefused)

	require.Equal(t, cli.ExitFailure, harness.run("log", runID))
	require.Contains(t, harness.stderr.String(), "the log was pruned: the run ended longer ago than the retention")
	require.Empty(t, harness.stdout.String(), "no verdict is read from a pruned log (B72, B75)")
}

func TestLogRefusesANegativeOffset(t *testing.T) {
	harness := newHarness(t)

	require.Equal(t, cli.ExitFailure, harness.run("log", runID, "--offset", "-1"))
	require.False(t, harness.follower.called)
}

func TestRunsListsTheProjectsRuns(t *testing.T) {
	harness := newHarness(t)

	exit := harness.run("runs", "--state", "finished", "--json")

	require.Equal(t, cli.ExitGreen, exit)
	require.Equal(t, []cli.RunFilter{{Project: "project", State: cli.RunStateFinished}}, harness.api.filters)
	events := decodeEvents(t, harness.stdout.String())
	require.Len(t, events, 1)
	require.Equal(t, "run", events[0]["event"])
	require.Equal(t, runID, events[0]["id"])
	require.Equal(t, "green", events[0]["verdict"])
}

func TestRunsPrintsOneLinePerRun(t *testing.T) {
	harness := newHarness(t)

	require.Equal(t, cli.ExitGreen, harness.run("runs"))
	require.Equal(t, runID+"  finished   green      project  check  2026-12-01T10:00:00Z\n", harness.stdout.String())
}

func TestRunsRefusesAnUnknownState(t *testing.T) {
	harness := newHarness(t)

	require.Equal(t, cli.ExitFailure, harness.run("runs", "--state", "done"))
	require.Empty(t, harness.api.filters)
}

func TestCancelCancelsTheRun(t *testing.T) {
	harness := newHarness(t)

	require.Equal(t, cli.ExitGreen, harness.run("cancel", runID))
	require.Equal(t, []string{runID}, harness.api.cancels)
	require.Contains(t, harness.stderr.String(), "run "+runID+" cancelled")
}

func TestCancelReportsARefusal(t *testing.T) {
	harness := newHarness(t)
	harness.api.cancelError = &client.Error{Status: 409, Code: "conflict", Message: "the run is finished"}

	require.Equal(t, cli.ExitFailure, harness.run("cancel", runID, "--json"))
	events := decodeEvents(t, harness.stdout.String())
	require.Equal(t, "error", events[0]["event"])
	require.Contains(t, events[0]["message"], "the run is finished")
	require.Contains(t, harness.stderr.String(), "the run is finished", "an exit 4 says why on standard error, --json too")
}

func TestVersionPrintsTheVersion(t *testing.T) {
	harness := newHarness(t)

	require.Equal(t, cli.ExitGreen, harness.run("version"))
	require.Equal(t, "builder 1.2.3\n", harness.stdout.String())
}

func TestUnknownVerbFails(t *testing.T) {
	harness := newHarness(t)

	require.Equal(t, cli.ExitFailure, harness.run("explode"))
}

func TestAWrongCommandLineKeepsStandardOutputForEvents(t *testing.T) {
	harness := newHarness(t)

	require.Equal(t, cli.ExitFailure, harness.run("run", "check", "--json", "--bogus"))
	events := decodeEvents(t, harness.stdout.String())
	require.Len(t, events, 1, "no help on standard output")
	require.Equal(t, "error", events[0]["event"])
	require.Contains(t, events[0]["message"], "bogus")
}

func TestAPIPassesItsArgumentsAndSucceeds(t *testing.T) {
	harness := newHarness(t)
	var received []string
	harness.options.APICommands = func(_ context.Context, arguments []string) int {
		received = arguments
		return 0
	}

	require.Equal(t, cli.ExitGreen, harness.run("api", "runs", "list", "--limit", "5"))
	require.Equal(t, []string{"builder", "runs", "list", "--limit", "5"}, received)
	require.Empty(t, harness.stderr.String())
}

func TestAPIFailuresExitFourNeverAVerdict(t *testing.T) {
	for _, generatedCode := range []int{1, 2, 3} {
		t.Run(strconv.Itoa(generatedCode), func(t *testing.T) {
			harness := newHarness(t)
			harness.options.APICommands = func(context.Context, []string) int { return generatedCode }

			exit := harness.run("api", "runs", "list")

			require.Equal(t, cli.ExitFailure, exit, "1 to 3 mean red, errored and cancelled to a script (B63)")
			require.Contains(t, harness.stderr.String(), "the generated command's exit code "+strconv.Itoa(generatedCode))
		})
	}
}

func TestNewRefusesMissingCollaborators(t *testing.T) {
	_, err := cli.New(&cli.Options{})
	require.ErrorContains(t, err, "are required")
}

// harness runs the CLI against fakes of the API, the snapshot, the push and the log stream.
type harness struct {
	unit     follow.Unit // the unit the follower was made for
	t        *testing.T
	options  cli.Options
	api      *fakeAPI
	follower *fakeFollower
	// said, when set, collects what is written, for a test that waits for a line.
	said           *said
	stdout         *bytes.Buffer
	stderr         *bytes.Buffer
	connection     cli.Connection
	connections    []string
	snapshots      int
	snapshotError  error
	line           string
	lineError      error
	snapshotted    []string // the commits SnapshotCommit was asked for
	commitError    error
	commitTakes    time.Duration
	pushes         []push.Target
	settled        func(context.Context) bool // the last push's question whether to go on
	pushedCommit   string
	pushError      error
	pushErrors     []error // the errors of the first pushes, one each, before pushError
	interruptPush  bool
	failStdout     bool
	interrupt      context.CancelFunc
	connectionLock sync.Mutex
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	created := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	finished := created.Add(62 * time.Second)
	built := &harness{
		t: t,
		api: &fakeAPI{run: cli.Run{
			ID: runID, Project: "project", Recipe: "check", State: cli.RunStateFinished, Verdict: cli.VerdictGreen,
			ExitCode: new(0), CreatedAt: created, QueuedAt: new(created), StartedAt: new(created.Add(2 * time.Second)), FinishedAt: new(finished),
		}},
		follower: &fakeFollower{log: "compiling\nok\n", end: follow.End{State: "finished", Verdict: "green", ExitCode: new(0), Offset: 13}},
	}
	built.options = cli.Options{
		Version: "1.2.3",
		Environment: map[string]string{
			"BUILDER_URL": "https://builder.example.com", "BUILDER_API_KEY": "key", "BUILDER_PROJECT": "project",
		},
		HomeDirectory:    t.TempDir(),
		WorkingDirectory: t.TempDir(),
		NewAPI: func(connection cli.Connection) (cli.API, error) {
			built.connectionLock.Lock()
			defer built.connectionLock.Unlock()
			built.connection = connection
			return built.api, nil
		},
		NewFollower: func(connection cli.Connection) (cli.LogFollower, error) {
			built.unit, connection.Unit = connection.Unit, follow.Unit{}
			if connection != built.connection {
				return nil, errors.New("the follower got another connection than the API")
			}
			built.connections = append(built.connections, "Bearer")
			return built.follower, nil
		},
		TakeSnapshot: func(context.Context, string) (snapshot.Snapshot, error) {
			built.snapshots++
			return snapshot.Snapshot{Commit: commit, Tree: tree}, built.snapshotError
		},
		Line: func(context.Context, string) (string, error) { return built.line, built.lineError },
		SnapshotCommit: func(_ context.Context, _ string, of string) (snapshot.Snapshot, error) {
			built.snapshotted = append(built.snapshotted, of)
			time.Sleep(built.commitTakes)
			return snapshot.Snapshot{Commit: commit, Tree: tree}, built.commitError
		},
		PushSnapshot: func(ctx context.Context, _ string, taken snapshot.Snapshot, target push.Target) (string, error) {
			require.NotNil(t, target.Settled, "a push that landed or was refused by a collection is not retried blindly")
			require.NotNil(t, target.Waiting, "a push that waits for a server says so")
			built.settled, target.Settled, target.Waiting, target.Trust = target.Settled, nil, nil, nil
			built.pushes = append(built.pushes, target)
			built.pushedCommit = taken.Commit
			if built.interruptPush {
				built.interrupt() // Ctrl-C while the push runs
				<-ctx.Done()
				return "", ctx.Err()
			}
			if len(built.pushErrors) > 0 {
				failure := built.pushErrors[0]
				built.pushErrors = built.pushErrors[1:]
				return "", failure
			}
			return taken.Commit, built.pushError
		},
	}
	return built
}

func (h *harness) run(arguments ...string) cli.ExitCode {
	h.t.Helper()
	h.stdout, h.stderr = &bytes.Buffer{}, &bytes.Buffer{}
	h.options.Stdout, h.options.Stderr = h.stdout, h.stderr
	if h.said != nil {
		h.options.Stdout, h.options.Stderr = h.said.through(h.stdout), h.said.through(h.stderr)
	}
	if h.failStdout {
		h.options.Stdout = fullDisk{}
	}
	h.follower.reset()
	application, err := cli.New(&h.options)
	require.NoError(h.t, err)
	ctx, cancel := context.WithCancel(h.t.Context())
	defer cancel()
	h.follower.interruptWith = cancel
	h.interrupt = cancel
	return application.Run(ctx, append([]string{"builder"}, arguments...))
}

type fakeAPI struct {
	onRequest  func(ctx context.Context)
	parts      []cli.Run
	partsError error
	partReads  []string
	// failure is the first failure the run names while it is followed.
	failure     *api.FirstFailure
	toldFailure chan struct{}
	runErrors   int // reads of the run that fail before it answers
	// lookupErrors are the failures of the first reads of a run or its parts, one each.
	lookupErrors []error
	waitingReads int // reads of the run that answer waiting before it answers run
	// maintenanceUntil is the window's end a waiting read names (design B117).
	maintenanceUntil *time.Time
	reads            int
	// watched are the pushes of a watch of the run; nil pushes none.
	watched chan cli.Run
	// watching, when set, is handed the context of each watch.
	watching chan context.Context
	// firstReads are the answers of the first reads of a run, one each, before run.
	firstReads []cli.Run
	mutex      sync.Mutex
	run        cli.Run
	// requests are the run's requests without their id and hooks, which requestIDs and awaited
	// keep.
	requests   []cli.RunRequest
	requestIDs []uuid.UUID
	awaited    []bool
	// tokens, when set, are the push tokens of the requests in turn; "" answers a run that no
	// longer waits for its push.
	tokens []string
	// repeatedRunID, when set, is the run every request after the first answers.
	repeatedRunID string
	// requestFailure, when set, is a failed first attempt of a request the fake reports.
	requestFailure error
	cancels        []string
	filters        []cli.RunFilter
	cancelError    error
}

func (f *fakeAPI) WatchRun(ctx context.Context, _ string) (<-chan cli.Run, error) {
	if f.watching != nil {
		f.watching <- ctx
	}
	return f.watched, nil
}

func (f *fakeAPI) RequestRun(ctx context.Context, request cli.RunRequest) (cli.RequestedRun, error) {
	if f.onRequest != nil {
		f.onRequest(ctx)
	}
	if f.requestFailure != nil {
		request.Lost(f.requestFailure, 5*time.Minute)
		request.Back()
	}
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.requestIDs = append(f.requestIDs, request.RequestID)
	f.awaited = append(f.awaited, request.Lost != nil && request.Back != nil && request.FinishAttempts)
	request.RequestID, request.Lost, request.Back, request.Searching, request.FinishAttempts = uuid.Nil, nil, nil, nil, false
	f.requests = append(f.requests, request)
	token := pushToken
	if len(f.tokens) > 0 {
		token = f.tokens[min(len(f.requests), len(f.tokens))-1]
	}
	id := runID
	if f.repeatedRunID != "" && len(f.requests) > 1 {
		id = f.repeatedRunID
	}
	requested := cli.Run{ID: id, Project: request.Project, Recipe: request.Recipe, State: cli.RunStateWaiting}
	return cli.RequestedRun{Run: requested, RefName: "refs/runs/" + id, PushToken: token}, nil
}

func (f *fakeAPI) Run(context.Context, string) (cli.Run, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.reads++
	if err := f.lookupError(); err != nil {
		return cli.Run{}, err
	}
	if f.runErrors > 0 {
		f.runErrors--
		return cli.Run{}, errors.New("the server could not be reached")
	}
	if len(f.firstReads) > 0 {
		first := f.firstReads[0]
		f.firstReads = f.firstReads[1:]
		return first, nil
	}
	if f.waitingReads > 0 {
		f.waitingReads--
		return cli.Run{ID: f.run.ID, State: cli.RunStateWaiting, MaintenanceUntil: f.maintenanceUntil}, nil
	}
	return f.run, nil
}

// FirstFailure answers failure at once, else waits for the follow's end.
func (f *fakeAPI) FirstFailure(ctx context.Context, _ string) (*api.FirstFailure, error) {
	f.mutex.Lock()
	failure := f.failure
	f.mutex.Unlock()
	if failure != nil {
		defer close(f.toldFailure)
		return failure, nil
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func (f *fakeAPI) RunParts(_ context.Context, id string) ([]cli.Run, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.partReads = append(f.partReads, id)
	if err := f.lookupError(); err != nil {
		return nil, err
	}
	return f.parts, f.partsError
}

func (f *fakeAPI) lookupError() error {
	if len(f.lookupErrors) == 0 {
		return nil
	}
	next := f.lookupErrors[0]
	f.lookupErrors = f.lookupErrors[1:]
	return next
}

func (f *fakeAPI) CancelRun(_ context.Context, id string) (cli.Run, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.cancels = append(f.cancels, id)
	if f.cancelError != nil {
		return cli.Run{}, f.cancelError
	}
	return cli.Run{ID: id, State: cli.RunStateCancelled}, nil
}

func (f *fakeAPI) Runs(_ context.Context, filter cli.RunFilter) ([]cli.Run, error) {
	f.filters = append(f.filters, filter)
	return []cli.Run{f.run}, nil
}

type fakeFollower struct {
	// firstEnds are the end frames of the first follows, one each, before end.
	firstEnds     []follow.End
	log           string
	end           follow.End
	err           error
	interrupt     bool
	interruptWith context.CancelFunc
	called        bool
	offset        int64
	followed      string
	// reconnectAt, when not 0, is a second connection the fake reports at that offset.
	reconnectAt int64
	// until, when set, holds the follow open until it returns.
	until func()
}

func (f *fakeFollower) reset() {
	f.called, f.offset = false, 0
}

func (f *fakeFollower) Follow(ctx context.Context, id string, offset int64, output io.Writer, events follow.Events) (follow.End, error) {
	f.called, f.offset, f.followed = true, offset, id
	events.Connected(offset, 1)
	if f.reconnectAt > 0 {
		events.Connected(f.reconnectAt, 2)
	}
	if _, err := io.WriteString(output, f.log); err != nil {
		return follow.End{}, err
	}
	if f.interrupt {
		f.interruptWith() // Ctrl-C while the log streams
		<-ctx.Done()
		return follow.End{}, ctx.Err()
	}
	if f.until != nil {
		f.until()
		f.until = nil
	}
	if len(f.firstEnds) > 0 {
		first := f.firstEnds[0]
		f.firstEnds = f.firstEnds[1:]
		return first, f.err
	}
	return f.end, f.err
}

func decodeEvents(t *testing.T, output string) []map[string]any {
	t.Helper()
	var events []map[string]any
	scanner := bufio.NewScanner(strings.NewReader(output))
	for scanner.Scan() {
		var event map[string]any
		require.NoError(t, json.Unmarshal(scanner.Bytes(), &event), "every line is one JSON object: %q", scanner.Text())
		events = append(events, event)
	}
	return events
}

func lastLine(text string) string {
	lines := strings.Split(strings.TrimRight(text, "\n"), "\n")
	return lines[len(lines)-1]
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
}

// commitInRepository makes directory a repository with one commit and answers its id.
func commitInRepository(t *testing.T, directory string) string {
	t.Helper()
	configuration := filepath.Join(t.TempDir(), "gitconfig")
	writeFile(t, configuration, "[user]\n\tname = Test\n\temail = test@example.com\n")
	t.Setenv("GIT_CONFIG_GLOBAL", configuration)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	for _, arguments := range [][]string{{"init", "-q"}, {"commit", "-q", "--allow-empty", "-m", "first"}} {
		output, err := exec.CommandContext(t.Context(), "git", append([]string{"-C", directory}, arguments...)...).CombinedOutput()
		require.NoError(t, err, "%s", output)
	}
	output, err := exec.CommandContext(t.Context(), "git", "-C", directory, "rev-parse", "HEAD").Output()
	require.NoError(t, err)
	return strings.TrimSpace(string(output))
}

type fullDisk struct{}

func (fullDisk) Write([]byte) (int, error) { return 0, errors.New("disk full") }

// A followed run says its load under the verdict line, and --json carries it (B133).
func TestRunSaysTheLoadOfARunThatIsNotGreen(t *testing.T) {
	red := func(t *testing.T) *harness {
		t.Helper()
		harness := newHarness(t)
		harness.api.run.Verdict, harness.api.run.ExitCode = cli.VerdictRed, new(1)
		harness.api.run.Load = &api.RunLoad{ThrottledPercent: new(45.0), Neighbours: new(int64(2))}
		harness.follower.end = follow.End{State: "finished", Verdict: "red", ExitCode: new(1), Offset: 13}
		return harness
	}

	text := red(t)
	require.Equal(t, cli.ExitRed, text.run("run", "check"))
	require.Contains(t, text.stderr.String(), "\nload: throttled in 45% of periods  neighbours 2\n")

	events := red(t)
	require.Equal(t, cli.ExitRed, events.run("run", "check", "--json"))
	decoded := decodeEvents(t, events.stdout.String())
	load, is := decoded[len(decoded)-1]["load"].(map[string]any)
	require.True(t, is, "the end event carries the load")
	require.InDelta(t, 45, load["throttledPercent"], 0)
	require.InDelta(t, 2, load["neighbours"], 0)
}

// A run an agent took ends its line with the agent's name, and --json carries it.
func TestRunsNamesTheAgentOfARun(t *testing.T) {
	harness := newHarness(t)
	harness.api.run.Agent = "agent-1"

	require.Equal(t, cli.ExitGreen, harness.run("runs"))
	require.Equal(t, runID+"  finished   green      project  check  2026-12-01T10:00:00Z  agent-1\n", harness.stdout.String())
}

func TestRunsJSONCarriesTheAgent(t *testing.T) {
	harness := newHarness(t)
	harness.api.run.Agent = "agent-1"

	require.Equal(t, cli.ExitGreen, harness.run("runs", "--json"))
	require.Equal(t, "agent-1", decodeEvents(t, harness.stdout.String())[0]["agent"])
}

// An agent's name stays on its run's line, whatever characters its key was given.
func TestRunsEscapesAnAgentsName(t *testing.T) {
	harness := newHarness(t)
	harness.api.run.Agent = "builder\nnight\x1b[2J"

	require.Equal(t, cli.ExitGreen, harness.run("runs"))
	require.Contains(t, harness.stdout.String(), `  "builder\nnight\x1b[2J"`+"\n")
	require.Equal(t, 1, strings.Count(harness.stdout.String(), "\n"))
}

// What was read of the run to decide whether to push again is not thrown away: when the read
// after the failed push fails, the CLI follows the run it knows to be queued.
func TestRunFollowsTheRunItReadWhenTheNextReadFails(t *testing.T) {
	harness := newHarness(t)
	queued := cli.Run{ID: runID, Project: "project", Recipe: "check", State: cli.RunStateQueued, Tree: tree}
	harness.api.firstReads = []cli.Run{queued}
	harness.options.PushSnapshot = func(ctx context.Context, _ string, _ snapshot.Snapshot, target push.Target) (string, error) {
		require.True(t, target.Settled(ctx))
		harness.api.runErrors = 1
		return "", errors.New("error: RPC failed; curl 56 the answer was cut")
	}

	exit := harness.run("run", "check")

	require.Equal(t, cli.ExitGreen, exit, harness.stderr.String())
	require.True(t, harness.follower.called)
}

// A cancellation seen while the push waited is honoured also when the push then fails before a
// pack was sent and the next read fails: nothing is cancelled a second time.
func TestRunHonoursACancellationSeenBeforeAPushThatSentNothing(t *testing.T) {
	harness := newHarness(t)
	harness.api.firstReads = []cli.Run{{ID: runID, Project: "project", Recipe: "check", State: cli.RunStateCancelled}}
	harness.options.PushSnapshot = func(ctx context.Context, _ string, _ snapshot.Snapshot, target push.Target) (string, error) {
		require.True(t, target.Settled(ctx))
		harness.api.runErrors = 1
		return "", fmt.Errorf("%w: the server could not be reached", push.ErrNotSent)
	}

	exit := harness.run("run", "check")

	require.Equal(t, cli.ExitCancelled, exit, harness.stderr.String())
	require.Empty(t, harness.api.cancels)
}
