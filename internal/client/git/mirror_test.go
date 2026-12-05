package git_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/cgi" //nolint:gosec // G504 is about Go before 1.6.3; the tests serve git's http-backend with it
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
)

// origin is a code host: a working tree served by git's own http-backend, protocol version 2
// included, with the request bodies it received.
type origin struct {
	*checkout
	server *httptest.Server
	mutex  sync.Mutex
	bodies [][]byte
}

func newOrigin(t *testing.T) *origin {
	t.Helper()
	served := &origin{checkout: newCheckout(t)}
	served.git("checkout", "--quiet", "-b", "main")
	program, err := exec.LookPath("git")
	require.NoError(t, err)
	backend := &cgi.Handler{Path: program, Args: []string{"http-backend"}, Env: []string{
		"GIT_PROJECT_ROOT=" + served.directory, "GIT_HTTP_EXPORT_ALL=1", "GIT_CONFIG_NOSYSTEM=1",
		"GIT_CONFIG_GLOBAL=" + os.DevNull, "HOME=" + t.TempDir(),
	}}
	served.server = httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		body, _ := io.ReadAll(request.Body)
		served.mutex.Lock()
		served.bodies = append(served.bodies, body)
		served.mutex.Unlock()
		request.Body = io.NopCloser(bytes.NewReader(body))
		request.ContentLength = int64(len(body))
		backend.ServeHTTP(writer, request)
	}))
	t.Cleanup(served.server.Close)
	return served
}

func (o *origin) url() string { return o.server.URL + "/.git" }

// commitFile commits one file on the current branch and answers the commit.
func (o *origin) commitFile(name, content string) string {
	o.t.Helper()
	o.write(name, content)
	o.git("add", "-A")
	o.git("commit", "--quiet", "-m", name)
	return o.git("rev-parse", "HEAD")
}

// received says whether any request body the origin received names id, gzip-compressed or not.
func (o *origin) received(t *testing.T, id string) bool {
	t.Helper()
	o.mutex.Lock()
	defer o.mutex.Unlock()
	for _, body := range o.bodies {
		if reader, err := gzip.NewReader(bytes.NewReader(body)); err == nil {
			if inflated, err := io.ReadAll(reader); err == nil {
				body = inflated
			}
		}
		if bytes.Contains(body, []byte(id)) {
			return true
		}
	}
	return false
}

func newMirror(t *testing.T) (*git.Repositories, uuid.UUID) {
	t.Helper()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	return repositories, project
}

var testLimits = model.NewFetchLimits(64)

func mirrorFetch(project uuid.UUID, url string, branches []string, seeds map[string]string) git.MirrorFetch {
	return git.MirrorFetch{
		Project: project, Name: uuid.NewString() + "-protected", URL: url, Branches: branches, Seeds: seeds, Limits: testLimits,
	}
}

// publish stands in for the publication of a later step: the origin's branches under
// refs/origin/heads in the project's repository, fetched from the origin's directory.
func publish(t *testing.T, repositories *git.Repositories, project uuid.UUID, from *origin) map[string]string {
	t.Helper()
	path := repositories.Path(project)
	// No background maintenance: its lock file would come and go under a walk of the objects.
	runGit(t, path, "-c", "protocol.file.allow=always", "-c", "maintenance.auto=false", "-c", "gc.auto=0",
		"fetch", "--quiet", from.directory, "+refs/heads/*:refs/origin/heads/*")
	seeds := map[string]string{}
	for line := range strings.Lines(runGit(t, path, "for-each-ref", "--format=%(refname:lstrip=3) %(objectname)", "refs/origin/heads/")) {
		branch, id, _ := strings.Cut(strings.TrimSpace(line), " ")
		seeds[branch] = id
	}
	return seeds
}

func runGit(t *testing.T, directory string, arguments ...string) string {
	t.Helper()
	command := exec.CommandContext(t.Context(), "git", append([]string{"-C", directory}, arguments...)...)
	command.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull)
	output, err := command.CombinedOutput()
	require.NoError(t, err, string(output))
	return strings.TrimSpace(string(output))
}

func TestAFirstFetchBringsEveryAskedBranchIntoAScratchRepository(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	main := served.commitFile("README", "first\n")
	served.git("checkout", "--quiet", "-b", "release/1")
	release := served.commitFile("NOTES", "release\n")
	repositories, project := newMirror(t)

	fetched, err := repositories.FetchMirror(t.Context(), mirrorFetch(project, served.url(), []string{"main", "release/1"}, nil))

	require.NoError(t, err)
	require.Equal(t, map[string]string{"main": main, "release/1": release}, fetched.Heads)
	require.FileExists(t, fetched.Pack)
	require.Positive(t, fetched.PackBytes)
	configuration, err := os.ReadFile(filepath.Join(fetched.Directory, "config"))
	require.NoError(t, err)
	for _, entry := range []string{"alternateRefsPrefixes = refs/origin/heads/", "unpackLimit = 1", "allow = never", "refStorage = reftable"} {
		require.Contains(t, string(configuration), entry)
	}
	require.NoError(t, repositories.RemoveScratch(fetched.Directory))
	require.NoDirExists(t, fetched.Directory)
}

func TestAnIncrementalFetchNegotiatesWithTheMirrorsHeadsOnly(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	served.commitFile("README", "first\n")
	repositories, project := newMirror(t)
	seeds := publish(t, repositories, project, served)
	caller := newCheckout(t)
	caller.write("SECRET", "a caller's snapshot\n")
	snapshot := caller.snapshot()
	runGit(t, repositories.Path(project), "-c", "protocol.file.allow=always", "fetch", "--quiet", caller.directory, snapshot+":refs/accepted/run")
	next := served.commitFile("README", "second\n")

	fetched, err := repositories.FetchMirror(t.Context(), mirrorFetch(project, served.url(), []string{"main"}, seeds))

	require.NoError(t, err)
	require.Equal(t, map[string]string{"main": next}, fetched.Heads)
	require.True(t, served.received(t, seeds["main"]), "the mirror's head is a have")
	require.False(t, served.received(t, snapshot), "a caller's snapshot is never offered to the origin")
}

func TestABranchAtACommitTheMirrorHasNeedsNoPack(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	main := served.commitFile("README", "first\n")
	repositories, project := newMirror(t)
	seeds := publish(t, repositories, project, served)
	served.git("branch", "copy")

	fetched, err := repositories.FetchMirror(t.Context(), mirrorFetch(project, served.url(), []string{"main", "copy"}, seeds))

	require.NoError(t, err)
	require.Empty(t, fetched.Pack)
	require.Equal(t, map[string]string{"main": main, "copy": main}, fetched.Heads)
}

func TestAHeadOnObjectsOnlyACallerPushedIsRejectedUntilARefetch(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	head := served.commitFile("README", "first\n")
	repositories, project := newMirror(t)
	// A caller pushed this very history; the mirror has nothing (a repository renamed after the
	// mirror's refs were dropped): git's quick check then sends no request at all.
	runGit(t, repositories.Path(project), "-c", "protocol.file.allow=always", "fetch", "--quiet", served.directory, head+":refs/accepted/run")

	_, err := repositories.FetchMirror(t.Context(), mirrorFetch(project, served.url(), []string{"main"}, nil))

	var rejected *model.FetchRejectedError
	require.ErrorAs(t, err, &rejected)
	require.Equal(t, model.RejectionMissing, rejected.Check)
	require.True(t, rejected.WithoutPack)

	refetch := mirrorFetch(project, served.url(), []string{"main"}, nil)
	refetch.Refetch = true
	fetched, err := repositories.FetchMirror(t.Context(), refetch)
	require.NoError(t, err)
	require.NotEmpty(t, fetched.Pack, "the refetch brings every object from the origin")
	require.Equal(t, map[string]string{"main": head}, fetched.Heads)
}

func TestARevertToAnOlderBlobFromAServerWithBitmapsIsAccepted(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	served.commitFile("README", "old\n")
	served.commitFile("README", "new\n")
	repositories, project := newMirror(t)
	seeds := publish(t, repositories, project, served)
	served.git("revert", "--no-edit", "HEAD")
	served.git("repack", "-a", "-d", "-b", "--quiet")
	served.git("config", "pack.useBitmaps", "true")

	fetched, err := repositories.FetchMirror(t.Context(), mirrorFetch(project, served.url(), []string{"main"}, seeds))

	require.NoError(t, err)
	require.Equal(t, served.git("rev-parse", "HEAD"), fetched.Heads["main"])
}

func TestABranchGoneSinceTheListingIsSaidSo(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	served.commitFile("README", "first\n")
	repositories, project := newMirror(t)

	_, err := repositories.FetchMirror(t.Context(), mirrorFetch(project, served.url(), []string{"main", "gone"}, nil))

	require.ErrorIs(t, err, model.ErrOriginRefGone)
	entries, readErr := os.ReadDir(filepath.Join(filepath.Dir(repositories.Path(project)), "..", "origin-staging"))
	require.NoError(t, readErr)
	require.Empty(t, entries, "a failed step leaves no scratch repository")
}

func TestAStepThatPassesItsBudgetIsBounded(t *testing.T) {
	t.Parallel()
	repositories, project := newMirror(t)
	silent := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
		<-request.Context().Done()
	}))
	defer silent.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	_, err := repositories.FetchMirror(ctx, mirrorFetch(project, silent.URL+"/project.git", []string{"main"}, nil))

	var bounded *model.FetchBoundedError
	require.ErrorAs(t, err, &bounded)
	require.Equal(t, model.LimitBudget, bounded.Limit)
}

// scratchWith creates a scratch repository and places in it what an origin might have sent.
func scratchWith(t *testing.T, repositories *git.Repositories, fetch git.MirrorFetch, place func(directory string)) (*git.MirrorFetched, error) {
	t.Helper()
	directory, err := repositories.CreateScratch(t.Context(), fetch)
	require.NoError(t, err)
	t.Cleanup(func() { _ = repositories.RemoveScratch(directory) })
	place(directory)
	return repositories.ValidateScratch(t.Context(), directory, fetch)
}

func TestAPackWithAnObjectNoHeadNeedsIsRejected(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	head := served.commitFile("README", "first\n")
	repositories, project := newMirror(t)
	fetch := mirrorFetch(project, served.url(), []string{"main"}, nil)
	blob := served.writeBlob("an object no head needs\n")

	_, err := scratchWith(t, repositories, fetch, func(directory string) {
		packInto(t, served, directory, head+"\n", blob)
		runGit(t, directory, "update-ref", "refs/heads/main", head)
	})

	var rejected *model.FetchRejectedError
	require.ErrorAs(t, err, &rejected)
	require.Equal(t, model.RejectionExtra, rejected.Check)
}

func TestLooseObjectsOrASecondPackAreRejected(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	head := served.commitFile("README", "first\n")
	repositories, project := newMirror(t)
	fetch := mirrorFetch(project, served.url(), []string{"main"}, nil)

	_, err := scratchWith(t, repositories, fetch, func(directory string) {
		packInto(t, served, directory, head+"\n")
		runGit(t, directory, "update-ref", "refs/heads/main", head)
		runGitInput(t, directory, "a loose object\n", "hash-object", "-w", "--stdin")
	})
	var rejected *model.FetchRejectedError
	require.ErrorAs(t, err, &rejected)
	require.Equal(t, model.RejectionLooseObjects, rejected.Check)

	fetch.Name = uuid.NewString() + "-protected"
	_, err = scratchWith(t, repositories, fetch, func(directory string) {
		packInto(t, served, directory, head+"\n")
		packInto(t, served, directory, head+"\n", served.writeBlob("second pack\n"))
		runGit(t, directory, "update-ref", "refs/heads/main", head)
	})
	require.ErrorAs(t, err, &rejected)
	require.Equal(t, model.RejectionPacks, rejected.Check)
}

func TestAStepHoldsExactlyTheBranchesItAskedFor(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	head := served.commitFile("README", "first\n")
	repositories, project := newMirror(t)

	_, err := scratchWith(t, repositories, mirrorFetch(project, served.url(), []string{"main"}, nil), func(directory string) {
		packInto(t, served, directory, head+"\n")
		runGit(t, directory, "update-ref", "refs/heads/main", head)
		runGit(t, directory, "update-ref", "refs/heads/other", head)
	})

	var rejected *model.FetchRejectedError
	require.ErrorAs(t, err, &rejected)
	require.Equal(t, model.RejectionNames, rejected.Check)
}

func TestAScratchRepositoryOverItsQuotaIsBounded(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	served.commitFile("BIG", randomText(t, 256<<10))
	repositories, project := newMirror(t)
	fetch := mirrorFetch(project, served.url(), []string{"main"}, nil)
	fetch.Limits.ScratchBytes = 64 << 10

	_, err := repositories.FetchMirror(t.Context(), fetch)

	var bounded *model.FetchBoundedError
	require.ErrorAs(t, err, &bounded)
	require.Equal(t, model.LimitQuota, bounded.Limit)
}

func TestCleanStagingRemovesEveryLeftover(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	served.commitFile("README", "first\n")
	repositories, project := newMirror(t)
	fetched, err := repositories.FetchMirror(t.Context(), mirrorFetch(project, served.url(), []string{"main"}, nil))
	require.NoError(t, err)

	require.NoError(t, repositories.CleanStaging())

	require.NoDirExists(t, fetched.Directory)
	require.Error(t, repositories.RemoveScratch(repositories.Path(project)), "only scratch repositories are removed")
}

func TestTheMirrorPrerequisiteIsGit250WithCollisionDetection(t *testing.T) {
	t.Parallel()
	cases := map[string]bool{
		"git version 2.52.1\ncpu: x86_64\nSHA-1: SHA1_DC\nSHA-256: SHA256_BLK\n": true,
		"git version 2.50.0\nSHA-1: SHA1_DC\n":                                   true,
		"git version 3.0.0\nSHA-1: SHA1_DC\n":                                    true,
		"git version 2.49.1\ncpu: x86_64\n":                                      false,
		"git version 2.49.1\nSHA-1: SHA1_DC\n":                                   false,
		"git version 2.52.1\nSHA-1: OPENSSL\n":                                   false,
		"no version\n":                                                           false,
	}
	for output, available := range cases {
		err := git.MirrorPrerequisite(output)
		if available {
			require.NoError(t, err, output)
		} else {
			require.ErrorIs(t, err, model.ErrMirrorUnavailable, output)
		}
	}
	repositories, _ := newMirror(t)
	require.NotPanics(t, func() { _ = repositories.CheckMirrorPrerequisite(t.Context()) })
}

// writeBlob writes a blob into the origin's objects and answers its id.
func (o *origin) writeBlob(content string) string {
	o.t.Helper()
	output, err := o.runInput(content, "hash-object", "-w", "--stdin")
	require.NoError(o.t, err, output)
	return strings.TrimSpace(output)
}

// packInto writes a pack of the origin's objects into a scratch repository: the history of the
// commits in revisions plus the objects listed.
func packInto(t *testing.T, from *origin, directory, revisions string, objects ...string) {
	t.Helper()
	list := runGitInput(t, from.directory, revisions, "rev-list", "--objects", "--stdin")
	input := strings.Join(append([]string{list}, objects...), "\n") + "\n"
	runGitInput(t, from.directory, input, "pack-objects", "--quiet", filepath.Join(directory, "objects", "pack", "pack"))
}

func runGitInput(t *testing.T, directory, input string, arguments ...string) string {
	t.Helper()
	command := exec.CommandContext(t.Context(), "git", append([]string{"-C", directory}, arguments...)...)
	command.Stdin = strings.NewReader(input)
	command.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull)
	var stderr bytes.Buffer
	command.Stderr = &stderr
	output, err := command.Output()
	require.NoError(t, err, "git %v: %s", arguments, stderr.String())
	return strings.TrimSpace(string(output))
}

func TestGitsTextLeavesWithoutTheRelaysURL(t *testing.T) {
	t.Parallel()
	repositories, project := newMirror(t)
	missing := httptest.NewServer(http.NotFoundHandler())
	defer missing.Close()
	relayURL := missing.URL + "/0123456789abcdef0123456789abcdef/"

	_, err := repositories.FetchMirror(t.Context(), mirrorFetch(project, relayURL, []string{"main"}, nil))

	require.Error(t, err)
	require.NotContains(t, err.Error(), "0123456789abcdef0123456789abcdef")
	require.Contains(t, err.Error(), "<origin relay>")
}

func TestAPackWithMoreObjectsThanItsBoundIsBoundedBeforeAnyIsRead(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	for index := range 5 {
		served.commitFile(fmt.Sprintf("FILE-%d", index), fmt.Sprintf("%d\n", index))
	}
	repositories, project := newMirror(t)
	fetch := mirrorFetch(project, served.url(), []string{"main"}, nil)
	fetch.Limits.PackObjects = 4

	_, err := repositories.FetchMirror(t.Context(), fetch)

	var bounded *model.FetchBoundedError
	require.ErrorAs(t, err, &bounded)
	require.Equal(t, model.LimitObjects, bounded.Limit)
}

func TestMoreMissingObjectsThanAPackMayCarryIsABoundNotAProof(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	var older string
	for index := range 5 {
		older = served.commitFile(fmt.Sprintf("FILE-%d", index), fmt.Sprintf("%d\n", index))
	}
	head := served.commitFile("README", "last\n")
	repositories, project := newMirror(t)
	// The history before is in the mirror, pushed by a caller, but no seed reaches it: only the
	// seeds' walk, which an overflow skips, would find it there.
	runGit(t, repositories.Path(project), "-c", "protocol.file.allow=always", "fetch", "--quiet", served.directory, older+":refs/accepted/run")
	fetch := mirrorFetch(project, served.url(), []string{"main"}, nil)
	fetch.Limits.PackObjects = 4

	_, err := scratchWith(t, repositories, fetch, func(directory string) {
		packInto(t, served, directory, head+"\n^"+older+"\n") // three objects
		runGit(t, directory, "update-ref", "refs/heads/main", head)
	})

	var bounded *model.FetchBoundedError
	require.ErrorAs(t, err, &bounded, "the seeds' walk that might find them was not run: raise P")
	require.Equal(t, model.LimitObjects, bounded.Limit)
}

func TestAPackIndexWhoseFanOutDecreasesIsRefused(t *testing.T) {
	t.Parallel()
	index := []byte("\xfftOc\x00\x00\x00\x02")
	for entry := range 256 {
		count := uint32(1)
		if entry == 0 {
			count = 9 // above the count, then lower: find would read past the names
		}
		index = binary.BigEndian.AppendUint32(index, count)
	}
	index = append(index, make([]byte, 20)...)
	path := filepath.Join(t.TempDir(), "pack.idx")
	require.NoError(t, os.WriteFile(path, index, 0o600))

	require.ErrorContains(t, git.CheckPackIndex(path), "fan-out decreases")
}

func TestAPausedStepIsNoBudgetOfItsOwn(t *testing.T) {
	t.Parallel()
	repositories, project := newMirror(t)
	silent := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
		<-request.Context().Done()
	}))
	defer silent.Close()
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(500*time.Millisecond, cancel)

	_, err := repositories.FetchMirror(ctx, mirrorFetch(project, silent.URL+"/project.git", []string{"main"}, nil))

	require.ErrorIs(t, err, context.Canceled)
	require.False(t, errors.Is(err, model.ErrFetchBounded), "a cancel by a pause or a shutdown is not the budget")
}

func TestAMirrorCheckWhoseLimitExecFailsSaysTheMirrorIsUnavailable(t *testing.T) {
	t.Parallel()
	repositories, err := git.New(&git.Options{
		Runner: process.Exec{}, Program: "git", DataDirectory: t.TempDir(), MaximumPackBytes: 64 << 20,
		LimitExecutable: filepath.Join(t.TempDir(), "missing"),
	})
	require.NoError(t, err)

	require.ErrorIs(t, repositories.CheckMirrorPrerequisite(t.Context()), model.ErrMirrorUnavailable)
}

func TestOnlyGitsOwnLinesTellALimitOrAGoneRef(t *testing.T) {
	t.Parallel()
	require.True(t, git.GitSays("error: index-pack died of signal 24\nfatal: fetch-pack: invalid index-pack output\n", "died of signal 24"))
	require.True(t, git.GitSays("fatal: Out of memory, malloc failed (tried to allocate 1 bytes)\n", "Out of memory"))
	for _, origin := range []string{
		"remote: fatal: Out of memory, malloc failed\n",
		"\rremote: error: pack-objects died of signal 24\n",
		"remote: fatal: couldn't find remote ref refs/heads/x\n",
		"fatal: remote error: Out of memory\n",
		"fatal: remote error: died of signal 24\n",
		"fatal: remote error: couldn't find remote ref refs/heads/x\n",
	} {
		require.False(t, git.GitSays(origin, "Out of memory") || git.GitSays(origin, "died of signal 24") || git.GitSays(origin, "couldn't find remote ref"),
			"the origin's sideband says nothing of this server's processes: %q", origin)
	}
}

// boundRecorder runs the programs and records their invocations, for their bounds.
type boundRecorder struct {
	mutex       sync.Mutex
	invocations []process.Invocation
}

func (r *boundRecorder) Run(ctx context.Context, invocation process.Invocation) (process.Result, error) {
	r.mutex.Lock()
	r.invocations = append(r.invocations, invocation)
	r.mutex.Unlock()
	return process.Exec{}.Run(ctx, invocation)
}

func TestAStepsGitKeepsSixtyFourKibibytesOfItsStandardError(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	served.commitFile("README", "first\n")
	runner := &boundRecorder{}
	repositories, err := git.New(&git.Options{Runner: runner, Program: "git", DataDirectory: t.TempDir(), MaximumPackBytes: 64 << 20})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	project := uuid.Must(uuid.NewV7())

	_, err = repositories.FetchMirror(t.Context(), mirrorFetch(project, served.url(), []string{"main"}, nil))
	require.NoError(t, err)
	_, err = repositories.MirrorHeads(t.Context(), project)
	require.NoError(t, err)

	bound := func(argument string) int {
		for _, invocation := range runner.invocations {
			if slices.Contains(invocation.Arguments, argument) {
				return invocation.StderrBound
			}
		}
		t.Fatalf("no git call with %s", argument)
		return 0
	}
	require.Equal(t, 64<<10, bound("fetch"), "B111: the origin's text is read with a bound of 64 KiB")
	require.Zero(t, bound("refs/origin/heads/"), "a call outside a step keeps the general bound")
}

func TestGitsLastLineIsClassifiedPastTheOriginsTextAtTheBound(t *testing.T) {
	t.Parallel()
	// 120 KiB of the origin's sideband, then git's own last words: the bound keeps both ends.
	script := "i=0; while [ $i -lt 3000 ]; do echo 'remote: counting objects, a line of the origin'; i=$((i+1)); done >&2; " +
		"echo 'fatal: Out of memory, malloc failed (tried to allocate 1 bytes)' >&2; exit 128"
	_, err := process.Exec{}.Run(t.Context(), process.Invocation{Program: "sh", Arguments: []string{"-c", script}, StderrBound: git.MirrorStderrBytes})
	require.Error(t, err)

	var bounded *model.FetchBoundedError
	require.ErrorAs(t, git.ClassifyStepFailure(t.Context(), err), &bounded)
	require.Equal(t, model.LimitMemory, bounded.Limit)
}
