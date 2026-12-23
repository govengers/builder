package push_test

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/pem"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/cgi" //nolint:gosec // G504: the httpoxy issue was fixed in Go 1.6.3; the test serves git's own http-backend
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/push"
	"github.com/govengers/builder/internal/snapshot"
	"github.com/govengers/builder/internal/testprocess"
)

const (
	runID     = "0195f2a4-7c1e-7b8a-9d3f-2a1b3c4d5e6f"
	pushToken = "push-token-that-must-not-leak"
)

func TestPushCreatesTheRunRef(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	caller := newCallerRepository(t)
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)
	refsBefore := caller.git("for-each-ref")

	err = pushOf(newPusher(t).Push(t.Context(), caller.root, taken, remote.target()))

	require.NoError(t, err)
	require.Equal(t, taken.Commit, remote.git("rev-parse", "refs/runs/"+runID))
	require.Equal(t, taken.Tree, remote.git("rev-parse", "refs/runs/"+runID+"^{tree}"))
	require.Equal(t, refsBefore, caller.git("for-each-ref"), "the caller's refs stay as they were")
	// the read of the bases (B68), then git's discovery and the pack
	require.Equal(t, []string{"GET /git/project.git/info/refs", "GET /git/project.git/info/refs", "POST /git/project.git/git-receive-pack"}, remote.authorizedRoutes())
}

func TestPushWorksFromASubdirectory(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	caller := newCallerRepository(t)
	caller.write("nested/file.txt", "nested\n")
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)

	require.NoError(t, pushOf(newPusher(t).Push(t.Context(), filepath.Join(caller.root, "nested"), taken, remote.target())))

	require.Equal(t, taken.Commit, remote.git("rev-parse", "refs/runs/"+runID))
}

func TestPushIgnoresTheCallersGitSetup(t *testing.T) {
	remote := newGitRemote(t)
	trap := t.TempDir()
	caughtCredential := filepath.Join(trap, "credential")
	caughtHook := filepath.Join(trap, "hook")
	caughtAskpass := filepath.Join(trap, "askpass")
	hooks := filepath.Join(trap, "hooks")
	testprocess.WriteExecutable(t, filepath.Join(hooks, "pre-push"), "#!/bin/sh\necho hook >> '"+caughtHook+"'\nexit 1\n")
	testprocess.WriteExecutable(t, filepath.Join(trap, "askpass.sh"), "#!/bin/sh\necho \"$@\" >> '"+caughtAskpass+"'\necho wrong\n")
	hostile := strings.Join([]string{
		"[user]", "\tname = Test", "\temail = test@example.com",
		"[credential]", "\thelper = \"!f() { cat >> '" + caughtCredential + "'; }; f\"",
		"[core]", "\thooksPath = " + hooks,
		"[url \"http://127.0.0.1:9/\"]", "\tinsteadOf = " + remote.server.URL + "/",
		"[http]", "\textraHeader = X-Hostile: yes",
		"[push]", "\tgpgSign = true",
	}, "\n") + "\n"
	globalConfiguration := filepath.Join(trap, "gitconfig")
	require.NoError(t, os.WriteFile(globalConfiguration, []byte(hostile), 0o600))
	t.Setenv("GIT_CONFIG_GLOBAL", globalConfiguration)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	caller := newCallerRepository(t)
	caller.git("config", "--local", "url.http://127.0.0.1:9/.insteadOf", remote.server.URL+"/")
	testprocess.WriteExecutable(t, filepath.Join(caller.root, ".git", "hooks", "pre-push"), "#!/bin/sh\nexit 1\n")
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)
	t.Setenv("GIT_ASKPASS", filepath.Join(trap, "askpass.sh"))
	t.Setenv("GIT_TRACE", filepath.Join(trap, "trace"))
	t.Setenv("GIT_CURL_VERBOSE", "1")

	err = pushOf(newPusher(t).Push(t.Context(), caller.root, taken, remote.target()))

	require.NoError(t, err)
	require.Equal(t, taken.Commit, remote.git("rev-parse", "refs/runs/"+runID))
	require.NoFileExists(t, caughtCredential, "no credential helper ran")
	require.NoFileExists(t, caughtHook, "no hook ran")
	require.NoFileExists(t, caughtAskpass, "no askpass ran")
	trace, err := os.ReadFile(filepath.Join(trap, "trace")) //nolint:gosec // G304: a file below the test's temporary directory
	require.NoError(t, err, "the caller-side rev-parse still traces")
	require.NotContains(t, string(trace), "push", "the push itself traced nothing")
	require.Empty(t, remote.hostileHeaders(), "the caller's extra headers stayed home")
}

func TestPushKeepsTheTokenOutOfArgumentsAndConfiguration(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	caller := newCallerRepository(t)
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)
	arguments := recordGitArguments(t)

	require.NoError(t, pushOf(newPusher(t).Push(t.Context(), caller.root, taken, remote.target())))

	recorded, err := os.ReadFile(arguments) //nolint:gosec // G304: a file below the test's temporary directory
	require.NoError(t, err)
	require.Contains(t, string(recorded), "push")
	require.NotContains(t, string(recorded), pushToken)
	configuration, err := os.ReadFile(filepath.Join(caller.root, ".git", "config"))
	require.NoError(t, err)
	require.NotContains(t, string(configuration), pushToken)
}

func TestPushFailsOnAWrongTokenWithoutShowingIt(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	caller := newCallerRepository(t)
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)
	target := remote.target()
	target.PushToken = "a-wrong-token-that-must-not-leak"

	err = pushOf(newPusher(t).Push(t.Context(), caller.root, taken, target))

	require.ErrorIs(t, err, push.ErrTokenRefused)
	require.NotContains(t, err.Error(), target.PushToken)
	require.NotContains(t, err.Error(), "YS13cm9uZy10b2tlbi10aGF0LW11c3Qtbm90LWxlYWs")
	require.Contains(t, err.Error(), runID)
	require.Empty(t, remote.git("for-each-ref"))
}

func TestPushRetriesATransientFailure(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	remote.failures = 2
	caller := newCallerRepository(t)
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)

	require.NoError(t, pushOf(newPusher(t).Push(t.Context(), caller.root, taken, remote.target())))

	require.Equal(t, taken.Commit, remote.git("rev-parse", "refs/runs/"+runID))
}

func TestPushGivesUpAfterTheMaximumAttempts(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	remote.failures, remote.failureStatus = 100, http.StatusInternalServerError
	caller := newCallerRepository(t)
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)

	err = pushOf(newPusher(t).Push(t.Context(), caller.root, taken, remote.target()))

	require.ErrorContains(t, err, "500")
	require.ErrorIs(t, err, push.ErrNotSent, "the pre-flight never got through: git push was not started")
	require.NotErrorIs(t, err, push.ErrTokenRefused)
	require.Equal(t, 3, remote.unavailable, "three reads of the references, no push")
}

// A change of leader takes longer than any count of attempts: while no leader answers, the push
// goes on for its patience, says so once per step and never shows its token.
func TestPushRidesOutAServerWithoutALeader(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	remote.failures = 8
	remote.packFailures, remote.packStatus = 8, http.StatusBadGateway
	caller := newCallerRepository(t)
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)
	var waited []string
	target := remote.target()
	target.Waiting = func(cause error, patience time.Duration) {
		require.Equal(t, 2*time.Minute, patience)
		waited = append(waited, cause.Error())
	}

	require.NoError(t, pushOf(newPusher(t).Push(t.Context(), caller.root, taken, target)))

	require.Equal(t, taken.Commit, remote.git("rev-parse", "refs/runs/"+runID))
	require.Len(t, waited, 2, "once for the read of the references, once for git push")
	require.NotContains(t, strings.Join(waited, " "), pushToken)
}

func TestPushGivesUpOnAServerAwayLongerThanItsPatience(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	remote.failures = 1000
	caller := newCallerRepository(t)
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)

	err = pushOf(newImpatientPusher(t).Push(t.Context(), caller.root, taken, remote.target()))

	require.ErrorContains(t, err, "503")
	require.ErrorIs(t, err, push.ErrNotSent)
}

// An outage that lasts is ended by the patience, 2 minutes by default, and not by a count of
// attempts. The bubble's clock runs through the waits and stands while git runs, so the test takes
// seconds and no load on the machine changes what it sees.
func TestPushKeepsAskingForAsLongAsItsPatienceLasts(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t) // outside the bubble: a server's waits are not the client's clock
	remote.failures = 1000
	caller := newCallerRepository(t)
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)

	synctest.Test(t, func(t *testing.T) {
		started := time.Now()

		err := pushOf(newPusher(t).Push(t.Context(), caller.root, taken, remote.target()))

		require.ErrorIs(t, err, push.ErrNotSent)
		require.GreaterOrEqual(t, time.Since(started), 110*time.Second, "the last wait ends at the patience")
		require.LessOrEqual(t, time.Since(started), 2*time.Minute)
		require.Greater(t, remote.unavailable, 20, "far more attempts than a server that answers is given")
	})
}

// git exits with a failure when the answer is cut after receive-pack's "ok": whether the run was
// queued is unknown, so the push goes again, unless the caller finds it settled.
func TestPushAfterACutAnswer(t *testing.T) {
	isolateGit(t)
	for _, settled := range []bool{false, true} {
		remote := newGitRemote(t)
		remote.cuts = 1
		caller := newCallerRepository(t)
		taken, err := snapshot.Take(t.Context(), caller.root)
		require.NoError(t, err)
		target := remote.target()
		target.Settled = func(context.Context) bool { return settled }

		err = pushOf(newPusher(t).Push(t.Context(), caller.root, taken, target))

		require.Equal(t, taken.Commit, remote.git("rev-parse", "refs/runs/"+runID), "git took the push")
		require.Equal(t, 1, remote.answers, "the pack is not sent twice (settled %t)", settled)
		if settled {
			require.Error(t, err, "the caller reads the run and decides")
			require.NotErrorIs(t, err, push.ErrNotSent)
			require.Equal(t, 2, remote.discoveries, "the read of the references and git push's own")
		} else {
			require.NoError(t, err)
			require.Equal(t, 3, remote.discoveries, "one more for the second git push, which finds the ref there")
		}
	}
}

func TestPushDoesNotRetryARefusal(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	caller := newCallerRepository(t)
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)
	target := remote.target()
	target.PushToken = "wrong"

	err = pushOf(newPusher(t).Push(t.Context(), caller.root, taken, target))
	require.ErrorIs(t, err, push.ErrNotSent, "a refused authentication sends no pack")
	require.Equal(t, 1, remote.unauthorized, "the pre-flight was refused; git push was not started")
}

func TestPushWorksWithSHA256(t *testing.T) {
	isolateGit(t)
	remote := newGitRemoteIn(t, "sha256")
	caller := newCallerRepositoryAt(t, t.TempDir(), "sha256")
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)
	require.Len(t, taken.Commit, 64)

	require.NoError(t, pushOf(newPusher(t).Push(t.Context(), caller.root, taken, remote.target())))

	require.Equal(t, taken.Commit, remote.git("rev-parse", "refs/runs/"+runID))
}

func TestPushWorksFromADirectoryWithALineBreak(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	caller := newCallerRepositoryAt(t, filepath.Join(t.TempDir(), "line\nbreak \"quoted\""), "sha1")
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)

	require.NoError(t, pushOf(newPusher(t).Push(t.Context(), caller.root, taken, remote.target())))

	require.Equal(t, taken.Commit, remote.git("rev-parse", "refs/runs/"+runID))
}

func TestPushSendsOnlyTheChangeOnTopOfAnAdvertisedBase(t *testing.T) {
	isolateGit(t)
	requireOnlyTheChange(t, newGitRemote(t))
}

func TestPushReadsTheBasesBehindAPrivateCertificateAuthority(t *testing.T) {
	isolateGit(t)
	requireOnlyTheChange(t, newTLSGitRemote(t))
}

// requireOnlyTheChange pushes a large tree, lets the server keep it as a base and pushes a change
// of one file: B68's proof.
func requireOnlyTheChange(t *testing.T, remote *gitRemote) {
	t.Helper()
	caller := newCallerRepository(t)
	for index := range 200 {
		caller.write(fmt.Sprintf("files/%03d.txt", index), strings.Repeat(fmt.Sprintf("line %d of a file that differs\n", index), 40))
	}
	first, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)
	pushed, err := newPusher(t).Push(t.Context(), caller.root, first, remote.target())
	require.NoError(t, err)
	require.Equal(t, first.Commit, pushed, "no base advertised: P(T) goes")
	wholeTree := remote.receivedBytes()
	remote.acceptAsBase(first)
	caller.write("files/007.txt", "one changed file\n")
	second, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)

	pushed, err = newPusher(t).Push(t.Context(), caller.root, second, remote.target())

	require.NoError(t, err)
	require.Equal(t, first.Commit, remote.git("rev-parse", pushed+"^"), "the snapshot sits on the base P(T1)")
	require.Equal(t, second.Tree, remote.git("rev-parse", pushed+"^{tree}"))
	change := remote.receivedBytes() - wholeTree
	require.Less(t, change*20, wholeTree, "the pack carries the change, not the tree: %d bytes after %d", change, wholeTree)
}

func TestPushKeepsEveryChainTwoCommitsDeep(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	caller := newCallerRepository(t)
	first, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)
	_, err = newPusher(t).Push(t.Context(), caller.root, first, remote.target())
	require.NoError(t, err)
	remote.acceptAsBase(first)
	for change := range 3 {
		caller.write("file.txt", fmt.Sprintf("change %d\n", change))
		taken, err := snapshot.Take(t.Context(), caller.root)
		require.NoError(t, err)

		pushed, err := newPusher(t).Push(t.Context(), caller.root, taken, remote.target())

		require.NoError(t, err)
		require.Equal(t, "2", remote.git("rev-list", "--count", pushed), "a snapshot and its parentless base, never a longer chain")
		remote.acceptAsBase(taken) // the server keeps P(T) of the accepted tree, not the pushed commit
	}
}

func TestPushSendsPOfTWhenTheBaseHasTheSameTree(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	caller := newCallerRepository(t)
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)
	_, err = newPusher(t).Push(t.Context(), caller.root, taken, remote.target())
	require.NoError(t, err)
	remote.acceptAsBase(taken)

	pushed, err := newPusher(t).Push(t.Context(), caller.root, taken, remote.target())

	require.NoError(t, err)
	require.Equal(t, taken.Commit, pushed, "the same tree again: P(T) itself")
}

func TestPushIgnoresABaseTheRepositoryDoesNotHold(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	elsewhere := newCallerRepository(t)
	foreign, err := snapshot.Take(t.Context(), elsewhere.root)
	require.NoError(t, err)
	_, err = newPusher(t).Push(t.Context(), elsewhere.root, foreign, remote.target())
	require.NoError(t, err)
	remote.acceptAsBase(foreign)
	caller := newCallerRepository(t)
	caller.write("other.txt", "another repository\n")
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)

	pushed, err := newPusher(t).Push(t.Context(), caller.root, taken, remote.target())

	require.NoError(t, err)
	require.Equal(t, taken.Commit, pushed, "a base the caller lacks cannot be a parent")
}

func TestPushIgnoresABaseThatIsNoSnapshot(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	caller := newCallerRepository(t)
	head := caller.git("rev-parse", "HEAD")
	remote.git("fetch", "-q", caller.root, "HEAD")
	// A broken or hostile server names the caller's own HEAD as a base.
	remote.git("update-ref", "refs/bases/0195f2a4-0000-7000-8000-000000000099", head)
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)

	pushed, err := newPusher(t).Push(t.Context(), caller.root, taken, remote.target())

	require.NoError(t, err)
	require.Equal(t, taken.Commit, pushed, "an ordinary commit is never a parent: no history goes up")
}

func TestPushSaysAPackMayHaveGoneWhenTheUploadFailed(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	remote.packFailures, remote.packStatus = 100, http.StatusBadGateway
	caller := newCallerRepository(t)
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)

	_, err = newImpatientPusher(t).Push(t.Context(), caller.root, taken, remote.target())

	require.ErrorContains(t, err, "502")
	require.NotErrorIs(t, err, push.ErrNotSent, "the pack went out: the server may have it")
	require.NotErrorIs(t, err, push.ErrTokenRefused)
}

// A repeat of the run's request can replace the token between the pre-flight and the push
// (B131): the push itself is refused for it, and nothing was taken.
func TestPushSaysTheServerRefusedItsTokenAtThePack(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	remote.refuseTokenAtPack = true
	caller := newCallerRepository(t)
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)

	err = pushOf(newPusher(t).Push(t.Context(), caller.root, taken, remote.target()))

	require.ErrorIs(t, err, push.ErrTokenRefused)
	require.NotErrorIs(t, err, push.ErrNotSent, "the pre-flight passed: git push was started")
	require.Empty(t, remote.git("for-each-ref", "refs/runs/"))
}

// A push the server's object collection refuses, a pack under http.postBuffer or over it (where
// git may see the 503 only as a broken connection), is not tried again once the caller says the
// server refused it: the caller decides (B117).
func TestPushStopsAtARefusalOfTheServersCollection(t *testing.T) {
	isolateGit(t)
	for _, large := range []bool{false, true} {
		remote := newGitRemote(t)
		remote.refuseUnread = true
		caller := newCallerRepository(t)
		if large {
			content := make([]byte, 3<<20) // incompressible, over the default postBuffer of 1 MiB
			_, err := rand.Read(content)
			require.NoError(t, err)
			caller.write("large.bin", string(content))
		}
		taken, err := snapshot.Take(t.Context(), caller.root)
		require.NoError(t, err)
		asked := 0
		target := remote.target()
		target.Settled = func(context.Context) bool { asked++; return true }

		_, err = newPusher(t).Push(t.Context(), caller.root, taken, target)

		require.Error(t, err, "large %t", large)
		require.NotErrorIs(t, err, push.ErrNotSent, "git push was started: the server may have the pack")
		require.Equal(t, 1, remote.refused, "one attempt, never retried blindly (large %t)", large)
		require.LessOrEqual(t, asked, 1)
	}
}

func TestPushNeverCallsARefusalAfterTheUploadUnsent(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	remote.packFailures, remote.packStatus = 100, http.StatusUnauthorized // git then asks for a user name, as at the discovery
	caller := newCallerRepository(t)
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)

	_, err = newPusher(t).Push(t.Context(), caller.root, taken, remote.target())

	require.ErrorContains(t, err, "could not read Username")
	require.NotErrorIs(t, err, push.ErrNotSent, "git push was started: the server may have the pack")
}

func TestPushCommitsOntoABaseWhateverTheCallersConfiguration(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	caller := newCallerRepository(t)
	first, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)
	_, err = newPusher(t).Push(t.Context(), caller.root, first, remote.target())
	require.NoError(t, err)
	remote.acceptAsBase(first)
	caller.write("file.txt", "changed again\n")
	second, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)
	hostile := filepath.Join(t.TempDir(), "gitconfig")
	require.NoError(t, os.WriteFile(hostile, []byte("[safe]\n\tbareRepository = explicit\n[commit]\n\tgpgSign = true\n[core]\n\thooksPath = /nonexistent\n"), 0o600))
	t.Setenv("GIT_CONFIG_GLOBAL", hostile)

	pushed, err := newPusher(t).Push(t.Context(), caller.root, second, remote.target())

	require.NoError(t, err)
	require.Equal(t, first.Commit, remote.git("rev-parse", pushed+"^"))
}

func TestPushSkipsLargeObjectsAnAdvertisementNames(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	caller := newCallerRepository(t)
	caller.write("large.bin", strings.Repeat("0123456789abcdef", 1<<17)) // 2 MiB, over the read bound
	first, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)
	_, err = newPusher(t).Push(t.Context(), caller.root, first, remote.target())
	require.NoError(t, err)
	remote.acceptAsBase(first)
	// A newer "base" names the large blob: checking it must not read it.
	remote.git("update-ref", "refs/bases/0195f2a4-0000-7000-8000-999999999999", remote.git("rev-parse", first.Tree+":large.bin"))
	caller.write("file.txt", "changed once more\n")
	second, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)

	pushed, err := newPusher(t).Push(t.Context(), caller.root, second, remote.target())

	require.NoError(t, err)
	require.Equal(t, first.Commit, remote.git("rev-parse", pushed+"^"), "the large object was skipped by its size, the P(T) base used")
}

// TestPushReadsGitsMessagesWhateverTheCallersLocale: under German git writes "RPC fehlgeschlagen";
// the push still knows a failed upload as transient. (curl's own part of the message, "returned
// error: 502", stays English in every locale, so this holds with or without LC_ALL=C; the
// variable guards git's text.)
func TestPushReadsGitsMessagesWhateverTheCallersLocale(t *testing.T) {
	isolateGit(t)
	t.Setenv("LC_ALL", "de_DE.UTF-8")
	t.Setenv("LANG", "de_DE.UTF-8")
	t.Setenv("LANGUAGE", "de")
	remote := newGitRemote(t)
	remote.packFailures, remote.packStatus = 1, http.StatusBadGateway // git's "RPC failed; HTTP 502", translated without LC_ALL=C
	caller := newCallerRepository(t)
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)

	err = pushOf(newPusher(t).Push(t.Context(), caller.root, taken, remote.target()))

	require.NoError(t, err, "a failed upload is still known as transient and retried")
	require.Equal(t, taken.Commit, remote.git("rev-parse", "refs/runs/"+runID))
}

func TestPushRefusesARepositoryInAnotherObjectFormat(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t) // sha1, as every server repository in this milestone
	caller := newCallerRepositoryAt(t, t.TempDir(), "sha256")
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)

	_, err = newPusher(t).Push(t.Context(), caller.root, taken, remote.target())

	require.ErrorIs(t, err, push.ErrObjectFormat)
	require.ErrorIs(t, err, push.ErrNotSent, "git push was not started")
	require.ErrorContains(t, err, "this server's repositories use sha1; a sha256 repository cannot push to it yet")
	require.Zero(t, remote.packs, "no pack was sent")
}

func TestPushTriesAgainWhenItsBaseWasPruned(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	remote.refuseUnadvertisedParents()
	caller := newCallerRepository(t)
	first, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)
	_, err = newPusher(t).Push(t.Context(), caller.root, first, remote.target())
	require.NoError(t, err)
	remote.acceptAsBase(first)
	caller.write("file.txt", "a change on top of the base\n")
	second, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)
	// Another run pushes the base out between this push's read of the advertisement and its push.
	remote.pruneBasesAtDiscovery = remote.discoveries + 2

	pushed, err := newPusher(t).Push(t.Context(), caller.root, second, remote.target())

	require.NoError(t, err)
	require.Equal(t, second.Commit, pushed, "read again: no base left, so P(T)")
	require.Equal(t, second.Commit, remote.git("rev-parse", "refs/runs/"+runID))
}

func TestPushRefusesAnIncompleteTarget(t *testing.T) {
	testCases := []struct {
		name   string
		target push.Target
		want   string
	}{
		{name: "no scheme", target: push.Target{ServerURL: "example.com", Project: "p", RunID: "r", PushToken: "t"}, want: "not http or https"},
		{name: "another scheme with a password", target: push.Target{ServerURL: "ftp://user:secret@example.com", Project: "p", RunID: "r", PushToken: "t"}, want: "not http or https"},
		{name: "no port with a password", target: push.Target{ServerURL: "http://user:secret@example.com:abc", Project: "p", RunID: "r", PushToken: "t"}, want: "server URL"},
		{name: "no token", target: push.Target{ServerURL: "https://example.com", Project: "p", RunID: "r"}, want: "are required"},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			err := pushOf(newPusher(t).Push(t.Context(), t.TempDir(), snapshot.Snapshot{}, testCase.target))

			require.ErrorContains(t, err, testCase.want)
			require.NotContains(t, err.Error(), "secret")
		})
	}
}

// gitRemote is the server's git remote as B64 describes it: two routes behind basic
// authentication with the run's id and push token, served by git's own http-backend.
type gitRemote struct {
	t       *testing.T
	root    string
	server  *httptest.Server
	mutex   sync.Mutex
	routes  []string
	hostile []string
	// failures is how many authorized requests answer failureStatus (503 when zero) before the
	// remote works.
	failures      int
	failureStatus int
	// cuts is how many pushes are taken and reported "ok" before the answer is cut.
	cuts        int
	unavailable int
	// hangs is how many authorized requests get no answer at all, hung counts them.
	hangs, hung int
	// unstored is how many packs are answered as a server with standbys answers one it could not
	// store: receive-pack's report gives way to a sentence on the side band's error channel.
	unstored int
	// agents are the User-Agents of the requests.
	agents       []string
	unauthorized int
	// refuseTokenAtPack refuses the credentials of every pack, as after a token's rotation.
	refuseTokenAtPack bool
	packBytes         int64
	bases             int
	// packFailures packs are read and answered packStatus instead of being taken.
	packFailures int
	// refuseUnread answers every pack 503 before reading a byte, as the server does while its
	// object collection holds the repository (B117); git's probe of a large push is served.
	refuseUnread bool
	refused      int
	packStatus   int
	packs        int
	answers      int
	// discoveries counts the GETs of info/refs; at number pruneBasesAtDiscovery every base ref
	// is deleted, as when other runs push it out.
	discoveries           int
	pruneBasesAtDiscovery int
	// the discovery at number cutDiscovery is answered with what cut leaves of it
	cutDiscovery int
	cut          func(whole []byte) []byte
}

// count increments counter and answers its new value.
func (r *gitRemote) count(counter *int) int {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	*counter++
	return *counter
}

func newGitRemote(t *testing.T) *gitRemote {
	t.Helper()
	return newGitRemoteIn(t, "sha1")
}

func newGitRemoteIn(t *testing.T, objectFormat string) *gitRemote {
	t.Helper()
	return newGitRemoteWith(t, objectFormat, httptest.NewServer)
}

// newTLSGitRemote serves over TLS with a certificate authority of its own, which only
// GIT_SSL_CAINFO names: a private CA.
func newTLSGitRemote(t *testing.T) *gitRemote {
	t.Helper()
	remote := newGitRemoteWith(t, "sha1", httptest.NewTLSServer)
	authority := filepath.Join(t.TempDir(), "authority.pem")
	certificate := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: remote.server.Certificate().Raw})
	require.NoError(t, os.WriteFile(authority, certificate, 0o600))
	t.Setenv("GIT_SSL_CAINFO", authority)
	return remote
}

func newGitRemoteWith(t *testing.T, objectFormat string, newServer func(http.Handler) *httptest.Server) *gitRemote {
	t.Helper()
	root := t.TempDir()
	remote := &gitRemote{t: t, root: root}
	runGit(t, root, "init", "-q", "--bare", "--object-format="+objectFormat, "project.git")
	execPath := strings.TrimSpace(runGit(t, "", "--exec-path"))
	backend := &cgi.Handler{
		Path: filepath.Join(execPath, "git-http-backend"),
		Env: []string{
			"GIT_PROJECT_ROOT=" + root,
			"GIT_HTTP_EXPORT_ALL=1",
			"GIT_CONFIG_NOSYSTEM=1",
			"GIT_CONFIG_GLOBAL=" + os.DevNull,
			// http-backend serves receive-pack only to an authenticated user.
			"REMOTE_USER=" + runID,
		},
	}
	remote.server = newServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		remote.serve(writer, request, backend)
	}))
	t.Cleanup(remote.server.Close)
	return remote
}

func (r *gitRemote) serve(writer http.ResponseWriter, request *http.Request, backend http.Handler) {
	route := request.Method + " " + request.URL.Path
	allowed := (route == "GET /git/project.git/info/refs" && request.URL.Query().Get("service") == "git-receive-pack") ||
		route == "POST /git/project.git/git-receive-pack"
	if !allowed {
		http.NotFound(writer, request)
		return
	}
	user, password, ok := request.BasicAuth()
	if !ok || user != runID || password != pushToken || (r.refuseTokenAtPack && request.Method == http.MethodPost) {
		r.count(&r.unauthorized)
		writer.Header().Set("WWW-Authenticate", `Basic realm="builder"`)
		writer.WriteHeader(http.StatusUnauthorized)
		return
	}
	discovery := r.countDiscovery(request)
	r.mutex.Lock()
	r.agents = append(r.agents, request.UserAgent())
	r.mutex.Unlock()
	if r.count(&r.hung) <= r.hangs {
		<-request.Context().Done()
		return
	}
	if r.answeredUnstored(writer, request) {
		return
	}
	if r.count(&r.unavailable) <= r.failures {
		writer.WriteHeader(cmp.Or(r.failureStatus, http.StatusServiceUnavailable))
		return
	}
	if request.Method == http.MethodPost && r.refuseUnread && request.ContentLength != int64(len("0000")) {
		r.count(&r.refused)
		writer.Header().Set("Connection", "close")
		writer.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	if request.Method == http.MethodPost && r.count(&r.packs) <= r.packFailures {
		_, _ = io.Copy(io.Discard, request.Body) // the pack arrives, the answer is an error
		writer.WriteHeader(r.packStatus)
		return
	}
	r.mutex.Lock()
	r.routes = append(r.routes, route)
	if request.Header.Get("X-Hostile") != "" {
		r.hostile = append(r.hostile, route)
	}
	r.mutex.Unlock()
	request.Header.Del("Authorization")
	request.URL.Path = strings.TrimPrefix(request.URL.Path, "/git")
	request.Body = &countingBody{ReadCloser: request.Body, remote: r}
	if discovery != 0 && discovery == r.cutDiscovery {
		endEarly(writer, request, backend, r.cut)
		return
	}
	if request.Method == http.MethodPost && request.ContentLength != int64(len("0000")) && r.count(&r.answers) <= r.cuts {
		cutAnswer(writer, request, backend)
	}
	backend.ServeHTTP(writer, request)
}

// countDiscovery answers the number of a discovery, 0 for another request, and prunes the bases
// at the one that is to find them gone.
func (r *gitRemote) countDiscovery(request *http.Request) int {
	if request.Method != http.MethodGet {
		return 0
	}
	discovery := r.count(&r.discoveries)
	if discovery == r.pruneBasesAtDiscovery {
		for _, ref := range strings.Fields(r.git("for-each-ref", "--format=%(refname)", "refs/bases/")) {
			r.git("update-ref", "-d", ref)
		}
	}
	return discovery
}

// endEarly answers what cut leaves of the backend's answer, and ends the HTTP answer in order.
func endEarly(writer http.ResponseWriter, request *http.Request, backend http.Handler, cut func([]byte) []byte) {
	recorded := httptest.NewRecorder()
	backend.ServeHTTP(recorded, request)
	maps.Copy(writer.Header(), recorded.Header())
	writer.Header().Del("Content-Length")
	_, _ = writer.Write(cut(recorded.Body.Bytes()))
}

// cutAnswer has the backend take the push, sends its whole report and then drops the answer
// before its end, as a leader that could not queue the run does.
func cutAnswer(writer http.ResponseWriter, request *http.Request, backend http.Handler) {
	recorded := httptest.NewRecorder()
	backend.ServeHTTP(recorded, request)
	maps.Copy(writer.Header(), recorded.Header())
	writer.Header().Del("Content-Length")
	_, _ = writer.Write(recorded.Body.Bytes())
	_ = http.NewResponseController(writer).Flush()
	panic(http.ErrAbortHandler)
}

func (r *gitRemote) target() push.Target {
	return push.Target{ServerURL: r.server.URL, Project: "project", RunID: runID, PushToken: pushToken}
}

func (r *gitRemote) authorizedRoutes() []string {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	return append([]string(nil), r.routes...)
}

func (r *gitRemote) hostileHeaders() []string {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	return append([]string(nil), r.hostile...)
}

// git runs git on the server's repository with an empty configuration: the server's, not the
// caller's, whatever a test puts into the caller's.
func (r *gitRemote) git(arguments ...string) string {
	r.t.Helper()
	command := exec.CommandContext(r.t.Context(), "git", arguments...)
	command.Dir = filepath.Join(r.root, "project.git")
	command.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_CONFIG_NOSYSTEM=1")
	output, err := command.CombinedOutput()
	require.NoError(r.t, err, "git %v: %s", arguments, output)
	return strings.TrimSpace(string(output))
}

type callerRepository struct {
	t    *testing.T
	root string
}

func newCallerRepository(t *testing.T) callerRepository {
	t.Helper()
	return newCallerRepositoryAt(t, t.TempDir(), "sha1")
}

func newCallerRepositoryAt(t *testing.T, root, objectFormat string) callerRepository {
	t.Helper()
	require.NoError(t, os.MkdirAll(root, 0o750))
	repository := callerRepository{t: t, root: root}
	repository.git("init", "-q", "-b", "main", "--object-format="+objectFormat)
	repository.write("file.txt", "committed\n")
	repository.git("add", "--all")
	repository.git("commit", "-q", "--no-verify", "--no-gpg-sign", "-m", "first")
	repository.write("file.txt", "changed\n")
	return repository
}

func (r callerRepository) git(arguments ...string) string {
	r.t.Helper()
	return strings.TrimSpace(runGit(r.t, r.root, arguments...))
}

func (r callerRepository) write(path, content string) {
	r.t.Helper()
	absolute := filepath.Join(r.root, path)
	require.NoError(r.t, os.MkdirAll(filepath.Dir(absolute), 0o750))
	require.NoError(r.t, os.WriteFile(absolute, []byte(content), 0o600))
}

func runGit(t *testing.T, directory string, arguments ...string) string {
	t.Helper()
	command := exec.CommandContext(t.Context(), "git", arguments...)
	command.Dir = directory
	output, err := command.CombinedOutput()
	require.NoError(t, err, "git %v: %s", arguments, output)
	return string(output)
}

// isolateGit keeps the developer's git configuration out of the test (TST-013).
func isolateGit(t *testing.T) {
	t.Helper()
	configuration := filepath.Join(t.TempDir(), "gitconfig")
	require.NoError(t, os.WriteFile(configuration, []byte("[user]\n\tname = Test\n\temail = test@example.com\n"), 0o600))
	t.Setenv("GIT_CONFIG_GLOBAL", configuration)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
}

// recordGitArguments puts a git first on PATH that records its arguments and runs the real
// one; it answers the file the arguments go to.
func recordGitArguments(t *testing.T) string {
	t.Helper()
	real, err := exec.LookPath("git")
	require.NoError(t, err)
	shims := t.TempDir()
	recorded := filepath.Join(shims, "arguments")
	testprocess.WriteExecutable(t, filepath.Join(shims, "git"), "#!/bin/sh\necho \"$@\" >> '"+recorded+"'\nexec '"+real+"' \"$@\"\n")
	t.Setenv("PATH", shims+string(os.PathListSeparator)+os.Getenv("PATH"))
	return recorded
}

func newPusher(t *testing.T) *push.Pusher {
	t.Helper()
	pusher, err := push.New(&push.Options{InitialBackoff: time.Millisecond})
	require.NoError(t, err)
	return pusher
}

// newImpatientPusher gives up on a server that is away after two seconds.
func newImpatientPusher(t *testing.T) *push.Pusher {
	t.Helper()
	pusher, err := push.New(&push.Options{Patience: 2 * time.Second, InitialBackoff: 100 * time.Millisecond})
	require.NoError(t, err)
	return pusher
}

// pushOf drops the pushed commit of a Push for the tests that only check its error.
func pushOf(_ string, err error) error {
	return err
}

type countingBody struct {
	io.ReadCloser
	remote *gitRemote
}

func (c *countingBody) Read(data []byte) (int, error) {
	read, err := c.ReadCloser.Read(data)
	c.remote.mutex.Lock()
	c.remote.packBytes += int64(read)
	c.remote.mutex.Unlock()
	return read, err
}

func (r *gitRemote) receivedBytes() int64 {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	return r.packBytes
}

// acceptAsBase does what the server does once a run is accepted (B68): it writes P(T) of the
// run's tree by B67's recipe, points a new refs/bases/<run id> at it, and the run's ref goes
// away, so the next push may create it again. That the server's P(T) equals the CLI's is part
// of the contract.
func (r *gitRemote) acceptAsBase(accepted snapshot.Snapshot) {
	r.t.Helper()
	command := exec.CommandContext(r.t.Context(), "git", "commit-tree", "-m", "builder snapshot", accepted.Tree)
	command.Dir = filepath.Join(r.root, "project.git")
	command.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=builder", "GIT_AUTHOR_EMAIL=snapshot@builder.invalid", "GIT_AUTHOR_DATE=946684800 +0000",
		"GIT_COMMITTER_NAME=builder", "GIT_COMMITTER_EMAIL=snapshot@builder.invalid", "GIT_COMMITTER_DATE=946684800 +0000",
	)
	output, err := command.Output()
	require.NoError(r.t, err)
	serverP := strings.TrimSpace(string(output))
	require.Equal(r.t, accepted.Commit, serverP, "the server's P(T) is the CLI's")
	r.mutex.Lock()
	r.bases++
	name := fmt.Sprintf("refs/bases/0195f2a4-0000-7000-8000-%012d", r.bases)
	r.mutex.Unlock()
	r.git("update-ref", name, serverP)
	r.git("update-ref", "-d", "refs/runs/"+runID)
}

// refuseUnadvertisedParents installs the server's rule (B68) as a pre-receive hook: the parent of
// a pushed snapshot must be one of the base refs.
func (r *gitRemote) refuseUnadvertisedParents() {
	r.t.Helper()
	hook := `#!/bin/sh
while read old new ref; do
	parent=$(git rev-parse -q --verify "$new^" 2>/dev/null) || continue
	git for-each-ref --format='%(objectname)' refs/bases/ | grep -qx "$parent" && continue
	echo "builder: the parent of a snapshot must be one of the advertised base refs" >&2
	exit 1
done
`
	path := filepath.Join(r.root, "project.git", "hooks", "pre-receive")
	testprocess.WriteExecutable(r.t, path, hook)
}

// A server that takes the read of the references and says nothing is a server that is away: the
// read has a bound of its own, and the push goes on past it.
func TestPushRidesOutAReadOfTheReferencesThatHangs(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	remote.hangs = 1
	caller := newCallerRepository(t)
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)
	pusher, err := push.New(&push.Options{InitialBackoff: time.Millisecond, AdvertisementTimeout: 2 * time.Second})
	require.NoError(t, err)
	var waited atomic.Int32
	target := remote.target()
	target.Waiting = func(error, time.Duration) { waited.Add(1) }

	_, err = pusher.Push(t.Context(), caller.root, taken, target)

	require.NoError(t, err)
	require.EqualValues(t, 1, waited.Load())
}

// The lookup between two attempts gets what is left of the patience, and no attempt begins once
// it is spent.
func TestPushStartsNoAttemptAfterALookupThatOutlastedItsPatience(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	remote.failures = 1000
	caller := newCallerRepository(t)
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)
	pusher, err := push.New(&push.Options{Patience: 3 * time.Second, InitialBackoff: time.Millisecond})
	require.NoError(t, err)
	target := remote.target()
	bounded := false
	target.Settled = func(ctx context.Context) bool {
		_, bounded = ctx.Deadline()
		time.Sleep(3500 * time.Millisecond) // a lookup that does not heed its context
		return false
	}

	_, err = pusher.Push(t.Context(), caller.root, taken, target)

	require.Error(t, err)
	require.True(t, bounded)
	require.Equal(t, 1, remote.unavailable, "no second attempt")
}

// The server's events say which release of the CLI pushes, as they do for its other requests.
func TestPushNamesItsReleaseWithEveryRequest(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	caller := newCallerRepository(t)
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)
	pusher, err := push.New(&push.Options{UserAgent: "builder/v1.2.3"})
	require.NoError(t, err)

	_, err = pusher.Push(t.Context(), caller.root, taken, remote.target())

	require.NoError(t, err)
	require.NotEmpty(t, remote.agents)
	for _, agent := range remote.agents {
		require.Equal(t, "git/builder builder/v1.2.3", agent)
	}
}

// A leader that goes while it advertises its references ends the answer where it is, a whole
// HTTP answer with half of git's in it: the server is away, not refusing.
func TestPushRidesOutAnAdvertisementThatEndsEarly(t *testing.T) {
	const serviceLine = "001f# service=git-receive-pack\n0000"
	for name, cut := range map[string]func(whole []byte) []byte{
		"nothing":                     func([]byte) []byte { return nil },
		"the service line":            func(whole []byte) []byte { return whole[:len(serviceLine)] },
		"a part of the first line":    func(whole []byte) []byte { return whole[:len(serviceLine)+20] },
		"all but the end of the list": func(whole []byte) []byte { return whole[:len(whole)-len("0000")] },
	} {
		// the read of the references and git push's own discovery
		for _, discovery := range []int{1, 2} {
			t.Run(fmt.Sprintf("%s, discovery %d", name, discovery), func(t *testing.T) {
				isolateGit(t)
				remote := newGitRemote(t)
				remote.cutDiscovery, remote.cut = discovery, cut
				caller := newCallerRepository(t)
				taken, err := snapshot.Take(t.Context(), caller.root)
				require.NoError(t, err)

				commit, err := newPusher(t).Push(t.Context(), caller.root, taken, remote.target())

				require.NoError(t, err)
				require.Equal(t, commit, remote.git("rev-parse", "refs/runs/"+runID))
				require.Greater(t, remote.discoveries, discovery, "asked again")
			})
		}
	}
}

// answeredUnstored answers one of the unstored packs, and says whether request was one.
func (r *gitRemote) answeredUnstored(writer http.ResponseWriter, request *http.Request) bool {
	if request.Method != http.MethodPost || request.ContentLength == int64(len("0000")) {
		return false
	}
	r.mutex.Lock()
	r.unstored--
	left := r.unstored
	r.mutex.Unlock()
	if left < 0 {
		return false
	}
	_, _ = io.Copy(io.Discard, request.Body)
	writer.Header().Set("Content-Type", "application/x-git-receive-pack-result")
	message := "\x03builder: the server could not store this push for its standbys, push it again\n"
	_, _ = fmt.Fprintf(writer, "%04x%s", 4+len(message), message)
	return true
}

// A server with standbys that could not store a push says so and asks for it again; the
// hook's prefix is on the line, which makes every other refusal final.
func TestPushTriesAgainWhereTheServerAsksForIt(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	remote.unstored = 1
	caller := newCallerRepository(t)
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)

	commit, err := newPusher(t).Push(t.Context(), caller.root, taken, remote.target())

	require.NoError(t, err)
	require.Equal(t, commit, remote.git("rev-parse", "refs/runs/"+runID))
}
