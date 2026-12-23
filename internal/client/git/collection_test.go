package git_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
)

// collection is a repository with a reachable commit, for windows to collect.
type collection struct {
	repositories *git.Repositories
	project      uuid.UUID
	path         string
	caller       *checkout
	commit       string
}

func newCollection(t *testing.T) *collection {
	t.Helper()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	caller := newCheckout(t)
	caller.write("kept", "kept")
	commit := caller.commit(caller.tree())
	caller.git("push", "--quiet", repositories.Path(project), commit+":refs/bases/"+uuid.Must(uuid.NewV7()).String())
	return &collection{repositories: repositories, project: project, path: repositories.Path(project), caller: caller, commit: commit}
}

// git runs git in the repository.
func (c *collection) git(t *testing.T, input string, arguments ...string) string {
	t.Helper()
	output, err := c.caller.runInput(input, append([]string{"-C", c.path}, arguments...)...)
	require.NoError(t, err, output)
	return strings.TrimSpace(output)
}

// blob writes an unreachable loose blob, aged when old.
func (c *collection) blob(t *testing.T, content string, old bool) string {
	t.Helper()
	id := c.git(t, content, "hash-object", "-w", "--stdin")
	if old {
		aged := time.Now().Add(-24 * time.Hour)
		require.NoError(t, os.Chtimes(filepath.Join(c.path, "objects", id[:2], id[2:]), aged, aged))
	}
	return id
}

// packedBlob writes an unreachable blob into a pack of its own, aged when old, and answers the
// blob and the pack's path.
func (c *collection) packedBlob(t *testing.T, content string, old bool) (string, string) {
	t.Helper()
	id := c.git(t, content, "hash-object", "-w", "--stdin")
	name := c.git(t, id+"\n", "pack-objects", "-q", filepath.Join(c.path, "objects", "pack", "pack"))
	c.git(t, "", "prune-packed")
	pack := filepath.Join(c.path, "objects", "pack", "pack-"+name+".pack")
	if old {
		aged := time.Now().Add(-24 * time.Hour)
		require.NoError(t, os.Chtimes(pack, aged, aged))
	}
	return id, pack
}

func (c *collection) has(t *testing.T, object string) bool {
	t.Helper()
	_, err := c.caller.runInput("", "-C", c.path, "cat-file", "-e", object)
	return err == nil
}

// admitted admits every window.
func admitted(context.Context, int64, int64) (func(), error) { return func() {}, nil }

func generous(int64) time.Duration { return time.Minute }

func (c *collection) collect(t *testing.T, options model.CollectOptions) model.Collection {
	t.Helper()
	if options.Admit == nil {
		options.Admit = admitted
	}
	if options.Bound == nil {
		options.Bound = generous
	}
	if options.Drain == 0 {
		options.Drain = time.Second
	}
	return c.repositories.Collect(t.Context(), c.project, options)
}

// A window drops the unreachable objects older than the grace, packed and loose, and keeps the
// younger ones and everything a ref reaches; leftovers of any age go, a `.keep` of receive-pack
// with them, another `.keep` and its pack stay (B117).
func TestAWindowCollectsWhatTheGraceAllows(t *testing.T) {
	t.Parallel()
	repo := newCollection(t)
	oldLoose, freshLoose := repo.blob(t, "old loose", true), repo.blob(t, "fresh loose", false)
	oldPacked, _ := repo.packedBlob(t, "old packed", true)
	freshPacked, _ := repo.packedBlob(t, "fresh packed", false)
	kept, keptPack := repo.packedBlob(t, "kept by another keep", true)
	require.NoError(t, os.WriteFile(strings.TrimSuffix(keptPack, ".pack")+".keep", []byte("an operator's keep\n"), 0o600))
	received, receivedPack := repo.packedBlob(t, "left by a receive that died", true)
	receivedKeep := strings.TrimSuffix(receivedPack, ".pack") + ".keep"
	require.NoError(t, os.WriteFile(receivedKeep, []byte("receive-pack 123 on example.com\n"), 0o600))
	quarantine := filepath.Join(repo.path, "objects", "tmp_objdir-incoming-fresh")
	require.NoError(t, os.MkdirAll(filepath.Join(quarantine, "pack"), 0o750))
	temporary := filepath.Join(repo.path, "objects", "pack", ".tmp-123-pack-fresh.pack")
	require.NoError(t, os.WriteFile(temporary, []byte("x"), 0o600))

	collected := repo.collect(t, model.CollectOptions{})

	require.Equal(t, model.CollectionCollected, collected.Result, collected.Reason)
	require.True(t, repo.has(t, repo.commit), "a ref reaches it")
	require.False(t, repo.has(t, oldLoose), "unreachable and older than the grace, loose")
	require.False(t, repo.has(t, oldPacked), "unreachable and older than the grace, packed")
	require.False(t, repo.has(t, received), "its keep was receive-pack's, left by a receive that died")
	require.True(t, repo.has(t, freshLoose), "younger than the grace")
	require.True(t, repo.has(t, freshPacked), "younger than the grace")
	require.True(t, repo.has(t, kept), "under another keep")
	require.FileExists(t, keptPack, "a pack with another keep is untouched")
	require.NoFileExists(t, receivedKeep)
	require.NoDirExists(t, quarantine, "leftovers of any age go: no receive is in flight")
	require.NoFileExists(t, temporary)
	require.Positive(t, collected.Before.Objects)
	require.Less(t, collected.After.Objects, collected.Before.Objects)
	require.False(t, repo.repositories.CollectedAt(repo.project).IsZero(), "stamped")
	fsck(t, repo.path)
}

func fsck(t *testing.T, path string) {
	t.Helper()
	command := exec.CommandContext(t.Context(), "git", "-C", path, "fsck", "--connectivity-only", "--no-dangling")
	command.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull)
	output, err := command.CombinedOutput()
	require.NoError(t, err, "%s", output)
}

// The hazard closed (B117): a write under its hold that names an old unreachable object, paused
// before its ref moves, keeps a window waiting; the window runs once the write ended, and the
// object stays, now reachable.
func TestAWindowWaitsForAHoldThatNamesAnUnreachableObject(t *testing.T) {
	t.Parallel()
	repo := newCollection(t)
	old := repo.blob(t, "old unreachable", true)
	held, release, err := repo.repositories.Hold(t.Context(), repo.project, model.HoldIntake)
	require.NoError(t, err)
	_ = held

	done := make(chan model.Collection, 1)
	go func() { done <- repo.collect(t, model.CollectOptions{Drain: 30 * time.Second}) }()
	gate, _ := repo.repositories.CollectionFiles(repo.project)
	require.Eventually(t, func() bool { return !lockedBy(t, gate, syscall.LOCK_SH) }, 10*time.Second, 10*time.Millisecond, "the window closed the gate")
	select {
	case collected := <-done:
		t.Fatalf("the window ran past the hold: %s", collected.Result)
	case <-time.After(300 * time.Millisecond):
	}
	tree := repo.git(t, "100644 blob "+old+"\tnamed\n", "mktree")
	named := repo.git(t, "", "commit-tree", "-m", "names the old blob", tree)
	repo.git(t, "", "update-ref", "refs/runs/"+uuid.Must(uuid.NewV7()).String(), named)
	release()

	collected := <-done
	require.Equal(t, model.CollectionCollected, collected.Result, collected.Reason)
	require.True(t, repo.has(t, old), "a ref reaches it now")
	fsck(t, repo.path)
}

// receiveWithout sends receive-pack a pack holding commit and tree only, not the objects the
// tree names, creating ref: what a client that believes the repository has them sends.
func receiveWithout(t *testing.T, repo *collection, scratch *checkout, commit, tree string) string {
	ref := "refs/runs/" + uuid.Must(uuid.NewV7()).String()
	t.Helper()
	command := exec.CommandContext(t.Context(), "git", "-C", scratch.directory, "pack-objects", "--stdout")
	command.Stdin = strings.NewReader(commit + "\n" + tree + "\n")
	packed, err := command.Output()
	require.NoError(t, err)
	line := strings.Repeat("0", 40) + " " + commit + " " + ref + "\x00report-status\n"
	request := fmt.Sprintf("%04x%s0000", len(line)+4, line) + string(packed)
	receive := exec.CommandContext(t.Context(), "git", "receive-pack", repo.path)
	receive.Stdin = strings.NewReader(request)
	receive.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull)
	answer, _ := receive.CombinedOutput()
	return string(answer)
}

// Collector first (B117): a window deletes an old unreachable object; a push that names it
// afterwards is refused for the missing object, and nothing is corrupted. Before the window the
// same push is taken: receive-pack asks for the object, not for its reachability.
func TestAPushAfterAWindowThatDeletedItsObjectIsRefused(t *testing.T) {
	t.Parallel()
	repo := newCollection(t)
	old := repo.blob(t, "old unreachable", true)
	scratch := newCheckout(t)
	tree, err := scratch.runInput("100644 blob "+old+"\tnamed\n", "mktree", "--missing")
	require.NoError(t, err, tree)
	tree = strings.TrimSpace(tree)
	commit := scratch.commit(tree)
	require.Equal(t, model.CollectionCollected, repo.collect(t, model.CollectOptions{}).Result)
	require.False(t, repo.has(t, old))

	answer := receiveWithout(t, repo, scratch, commit, tree)

	require.NotContains(t, answer, "ok refs/runs/", "refused: %s", answer)
	fsck(t, repo.path)
}

// The hazard itself (B117): before any window, receive-pack takes a pack that names an old
// unreachable object it does not carry, and writes its ref, the object's time unchanged.
func TestReceivePackTakesAPackNamingAnUnreachableObject(t *testing.T) {
	t.Parallel()
	repo := newCollection(t)
	old := repo.blob(t, "old unreachable", true)
	loose := filepath.Join(repo.path, "objects", old[:2], old[2:])
	before, err := os.Stat(loose)
	require.NoError(t, err)
	scratch := newCheckout(t)
	tree, err := scratch.runInput("100644 blob "+old+"\tnamed\n", "mktree", "--missing")
	require.NoError(t, err, tree)
	tree = strings.TrimSpace(tree)
	commit := scratch.commit(tree)

	answer := receiveWithout(t, repo, scratch, commit, tree)

	require.Contains(t, answer, "ok refs/runs/", "taken: %s", answer)
	after, err := os.Stat(loose)
	require.NoError(t, err)
	require.Equal(t, before.ModTime(), after.ModTime(), "the object's time stays, so only a hold protects it")
}

// A hold in flight past the drain makes the repository busy and opens the gate again; so does a
// consolidation that runs (B117).
func TestABusyRepositoryIsLeftAsItIs(t *testing.T) {
	t.Parallel()
	repo := newCollection(t)
	_, release, err := repo.repositories.Hold(t.Context(), repo.project, model.HoldIntake)
	require.NoError(t, err)
	busy := repo.collect(t, model.CollectOptions{Drain: 200 * time.Millisecond})
	require.Equal(t, model.CollectionBusy, busy.Result)
	_, again, err := repo.repositories.Hold(t.Context(), repo.project, model.HoldIntake)
	require.NoError(t, err, "the gate is open again")
	again()
	release()

	consolidation, err := os.OpenFile(filepath.Join(repo.path, "builder-consolidation.lock"), os.O_RDWR|os.O_CREATE, 0o600)
	require.NoError(t, err)
	defer func() { require.NoError(t, consolidation.Close()) }()
	require.NoError(t, syscall.Flock(int(consolidation.Fd()), syscall.LOCK_EX))
	began := time.Now()
	require.Equal(t, model.CollectionBusy, repo.collect(t, model.CollectOptions{Drain: time.Minute}).Result)
	require.Less(t, time.Since(began), 5*time.Second, "a consolidation is never waited for")
}

// A ref naming a missing object, too little room, a repository that borrows objects: nothing
// is written (B117).
func TestAWindowThatCannotRunWritesNothing(t *testing.T) {
	t.Parallel()
	repo := newCollection(t)
	old := repo.blob(t, "old unreachable", true)
	refused := repo.collect(t, model.CollectOptions{Admit: func(context.Context, int64, int64) (func(), error) { return nil, model.ErrNoRoom }})
	require.Equal(t, model.CollectionNoRoom, refused.Result)
	require.True(t, repo.has(t, old), "nothing written")

	alternates := filepath.Join(repo.path, "objects", "info", "alternates")
	require.NoError(t, os.MkdirAll(filepath.Dir(alternates), 0o750))
	require.NoError(t, os.WriteFile(alternates, []byte("/nowhere\n"), 0o600))
	require.Equal(t, model.CollectionFailed, repo.collect(t, model.CollectOptions{}).Result)
	require.NoError(t, os.Remove(alternates))

	ref := filepath.Join(repo.path, "refs", "pins", uuid.Must(uuid.NewV7()).String())
	require.NoError(t, os.MkdirAll(filepath.Dir(ref), 0o750))
	require.NoError(t, os.WriteFile(ref, []byte(strings.Repeat("c", 40)+"\n"), 0o600))
	dangling := repo.collect(t, model.CollectOptions{})
	require.Equal(t, model.CollectionDangling, dangling.Result)
	require.True(t, repo.has(t, old), "nothing written")
}

// A window over its bound is killed with its group and drained: no object a ref reaches is lost,
// its leftovers go, and the next window finishes (B117).
func TestAWindowOverItsBoundIsKilled(t *testing.T) {
	t.Parallel()
	repo := newCollection(t)
	old := repo.blob(t, "old unreachable", true)
	timedOut := repo.collect(t, model.CollectOptions{Bound: func(int64) time.Duration { return time.Millisecond }})
	require.Equal(t, model.CollectionTimedOut, timedOut.Result, timedOut.Reason)
	require.True(t, repo.has(t, repo.commit))
	temporaries, err := filepath.Glob(filepath.Join(repo.path, "objects", "pack", ".tmp-*"))
	require.NoError(t, err)
	require.Empty(t, temporaries)
	fsck(t, repo.path)
	require.Equal(t, model.CollectionCollected, repo.collect(t, model.CollectOptions{}).Result)
	require.False(t, repo.has(t, old))
}

// A geometric consolidation after a window keeps the cruft pack as it is (B117).
func TestAConsolidationAfterAWindowKeepsTheCruftPack(t *testing.T) {
	t.Parallel()
	repo := newCollection(t)
	repo.blob(t, "fresh unreachable", false)
	require.Equal(t, model.CollectionCollected, repo.collect(t, model.CollectOptions{}).Result)
	cruft, err := filepath.Glob(filepath.Join(repo.path, "objects", "pack", "*.mtimes"))
	require.NoError(t, err)
	require.Len(t, cruft, 1)
	require.NoError(t, repo.repositories.Consolidate(t.Context(), repo.project))
	after, err := filepath.Glob(filepath.Join(repo.path, "objects", "pack", "*.mtimes"))
	require.NoError(t, err)
	require.Equal(t, cruft, after)
}

// A window names its end while it runs, its start plus its drain's and its bound's and the time of
// its checks and its measure, in whole seconds rounded up, and no longer once it ended (B117).
func TestAWindowNamesItsEndWhileItRuns(t *testing.T) {
	t.Parallel()
	repo := newCollection(t)
	_, release, err := repo.repositories.Hold(t.Context(), repo.project, model.HoldIntake)
	require.NoError(t, err)
	_, running := repo.repositories.WindowEnd(repo.project)
	require.False(t, running)
	began := time.Now()
	collected := make(chan model.Collection, 1)
	go func() {
		collected <- repo.repositories.Collect(t.Context(), repo.project, model.CollectOptions{
			Drain: 2 * time.Second, Bound: generous, Admit: admitted,
		})
	}()
	var end time.Time
	require.Eventually(t, func() bool {
		end, running = repo.repositories.WindowEnd(repo.project)
		return running
	}, 5*time.Second, 10*time.Millisecond)
	require.Zero(t, end.Nanosecond(), "whole seconds")
	promised := 2*time.Second + time.Minute + 40*time.Second // drain, bound, the three checks before and the measure after
	require.False(t, end.Before(began.Add(promised)))
	require.False(t, end.After(time.Now().Add(promised+time.Second)))
	require.Equal(t, model.CollectionBusy, (<-collected).Result, "the hold outlived the drain")
	release()
	_, running = repo.repositories.WindowEnd(repo.project)
	require.False(t, running, "an ended window names no end")
}

// invocationRecorder runs git and keeps the arguments of every invocation it ran with the files it
// handed down, read while it ran.
type invocationRecorder struct {
	process.Exec
	mutex       sync.Mutex
	invocations []recordedInvocation
}

type recordedInvocation struct {
	arguments []string
	inherited []os.FileInfo
}

func (r *invocationRecorder) Run(ctx context.Context, invocation process.Invocation) (process.Result, error) {
	recorded := recordedInvocation{arguments: invocation.Arguments}
	for _, file := range invocation.ExtraFiles {
		if info, err := file.Stat(); err == nil {
			recorded.inherited = append(recorded.inherited, info)
		}
	}
	r.mutex.Lock()
	r.invocations = append(r.invocations, recorded)
	r.mutex.Unlock()
	return r.Exec.Run(ctx, invocation)
}

// inherits says whether the invocation handed down the file at path.
func (i recordedInvocation) inherits(t *testing.T, path string) bool {
	t.Helper()
	want, err := os.Stat(path)
	require.NoError(t, err)
	return slices.ContainsFunc(i.inherited, func(info os.FileInfo) bool { return os.SameFile(info, want) })
}

// The window's processes inherit the gate, the lock and B75's consolidation lock: a server that
// dies mid-window leaves the repository exclusive and unconsolidated until its group ended, so
// no consolidation runs beside the leftover repack (B75, B117).
func TestTheWindowsProcessesHoldTheConsolidationLock(t *testing.T) {
	t.Parallel()
	runner := &invocationRecorder{}
	repositories, err := git.New(&git.Options{Runner: runner, Program: "git", DataDirectory: t.TempDir(), MaximumPackBytes: 64 << 20})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	collected := repositories.Collect(t.Context(), project, model.CollectOptions{Drain: time.Second, Bound: generous, Admit: admitted})
	require.Equal(t, model.CollectionCollected, collected.Result, collected.Reason)

	path := repositories.Path(project)
	gate, lock := repositories.CollectionFiles(project)
	steps := 0
	for _, invocation := range runner.invocations {
		if !slices.Contains(invocation.arguments, "repack") && !slices.Contains(invocation.arguments, "prune") {
			continue
		}
		steps++
		for _, held := range []string{gate, lock, filepath.Join(path, "builder-consolidation.lock")} {
			require.True(t, invocation.inherits(t, held), "%v inherits %s", invocation.arguments, filepath.Base(held))
		}
	}
	require.Equal(t, 2, steps, "the repack and the prune")
}

// A window that, measured under its exclusive lock, no longer fits gives the repository back as
// not reached, with nothing written (B117).
func TestAWindowThatNoLongerFitsIsNotReached(t *testing.T) {
	t.Parallel()
	repo := newCollection(t)
	old := repo.blob(t, "unreachable and old", true)
	collected := repo.collect(t, model.CollectOptions{Admit: func(context.Context, int64, int64) (func(), error) {
		return nil, fmt.Errorf("%w: grew past the pass's time", model.ErrNoTime)
	}})
	require.Equal(t, model.CollectionNotReached, collected.Result)
	require.True(t, repo.has(t, old), "nothing collected")
	_, release, err := repo.repositories.Hold(t.Context(), repo.project, model.HoldIntake)
	require.NoError(t, err, "gate and lock open again")
	release()
}

// A window whose context ended gives the repository back without the measure after it (B117).
func TestAWindowWhoseContextEndedIsNotMeasured(t *testing.T) {
	t.Parallel()
	repo := newCollection(t)
	ctx, cancel := context.WithCancel(t.Context())
	collected := repo.repositories.Collect(ctx, repo.project, model.CollectOptions{
		Drain: time.Second, Bound: generous,
		Admit: func(context.Context, int64, int64) (func(), error) { cancel(); return func() {}, nil },
	})
	require.Equal(t, model.CollectionFailed, collected.Result, "its work ended with its context")
	require.Zero(t, collected.After, "no measure after the end of its context")
}

// failingMeasure runs git, but fails every `count-objects` after the first: the measure after a
// window.
type failingMeasure struct {
	process.Exec
	mutex    sync.Mutex
	measures int
}

func (f *failingMeasure) Run(ctx context.Context, invocation process.Invocation) (process.Result, error) {
	if slices.Contains(invocation.Arguments, "count-objects") {
		f.mutex.Lock()
		f.measures++
		later := f.measures > 1
		f.mutex.Unlock()
		if later {
			return process.Result{}, errors.New("count-objects stalled")
		}
	}
	return f.Exec.Run(ctx, invocation)
}

// A measure after the window that fails is no measure: the counts after stay unknown and the
// window says why (B117).
func TestAFailedMeasureAfterTheWindowIsUnknown(t *testing.T) {
	t.Parallel()
	repositories, err := git.New(&git.Options{Runner: &failingMeasure{}, Program: "git", DataDirectory: t.TempDir(), MaximumPackBytes: 64 << 20})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	collected := repositories.Collect(t.Context(), project, model.CollectOptions{Drain: time.Second, Bound: generous, Admit: admitted})
	require.Equal(t, model.CollectionCollected, collected.Result, collected.Reason)
	require.Zero(t, collected.After)
	require.ErrorContains(t, collected.AfterError, "count-objects stalled")

	cancelled := newCollection(t)
	ctx, cancel := context.WithCancel(t.Context())
	unmeasured := cancelled.repositories.Collect(ctx, cancelled.project, model.CollectOptions{
		Drain: time.Second, Bound: generous,
		Admit: func(context.Context, int64, int64) (func(), error) { cancel(); return func() {}, nil },
	})
	require.ErrorIs(t, unmeasured.AfterError, context.Canceled, "skipped after its context ended")
}

// A repository that grew during the drain never keeps its window past the end it promised: the
// window measured under the exclusive lock that no longer fits before that end is not reached,
// nothing written, and the repository opens by the end (B117).
func TestAWindowNeverRunsPastTheEndItPromised(t *testing.T) {
	t.Parallel()
	repo := newCollection(t)
	old := repo.blob(t, "unreachable and old", true)
	calls := 0
	grown := func(int64) time.Duration { // the first bound is from the files before the drain
		calls++
		if calls == 1 {
			return time.Minute
		}
		return time.Hour
	}
	collected := repo.repositories.Collect(t.Context(), repo.project, model.CollectOptions{Drain: time.Second, Bound: grown, Admit: admitted})
	require.Equal(t, model.CollectionNotReached, collected.Result)
	require.ErrorIs(t, collected.Reason, model.ErrNoTime)
	require.True(t, repo.has(t, old), "nothing collected")
	_, running := repo.repositories.WindowEnd(repo.project)
	require.False(t, running, "open again")
}

// stallingRunner runs git, but a `for-each-ref` stalls until its context ends.
type stallingRunner struct{ process.Exec }

func (s stallingRunner) Run(ctx context.Context, invocation process.Invocation) (process.Result, error) {
	if slices.Contains(invocation.Arguments, "for-each-ref") {
		<-ctx.Done()
		return process.Result{}, ctx.Err()
	}
	return s.Exec.Run(ctx, invocation)
}

// The checks before a window are bounded on their own, inside a job too, whose context has no
// deadline: a stalled one gives the repository and its locks back within the bound (B117).
func TestAStalledCheckBeforeTheWindowGivesTheLocksBack(t *testing.T) {
	t.Parallel()
	repositories, err := git.New(&git.Options{Runner: stallingRunner{}, Program: "git", DataDirectory: t.TempDir(), MaximumPackBytes: 64 << 20})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	repositories.ShortenCheckWait(time.Second)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	began := time.Now()
	collected := repositories.Collect(t.Context(), project, model.CollectOptions{Drain: time.Second, Bound: generous, Admit: admitted})
	require.Equal(t, model.CollectionFailed, collected.Result)
	require.ErrorIs(t, collected.Reason, context.DeadlineExceeded)
	require.Less(t, time.Since(began), 10*time.Second, "within the checks' bound, not the one of production")
	gate, lock := repositories.CollectionFiles(project)
	require.True(t, lockedBy(t, gate, syscall.LOCK_EX), "the gate is open again")
	require.True(t, lockedBy(t, lock, syscall.LOCK_EX), "the lock is free again")
}

// The cleanup before a window reads no file that could stall it while it holds the repository: a
// `.keep` that is a FIFO stays, and the window ends by the end it promised (B117).
func TestAStalledLeftoverKeepsNoWindowPastItsEnd(t *testing.T) {
	t.Parallel()
	repo := newCollection(t)
	fifo := filepath.Join(repo.path, "objects", "pack", "pack-stalled.keep")
	require.NoError(t, syscall.Mkfifo(fifo, 0o600))
	collected := make(chan model.Collection, 1)
	go func() {
		collected <- repo.repositories.Collect(t.Context(), repo.project, model.CollectOptions{Drain: time.Second, Bound: generous, Admit: admitted})
	}()
	select {
	case collection := <-collected:
		require.Equal(t, model.CollectionCollected, collection.Result, collection.Reason)
	case <-time.After(2 * time.Minute): // a FIFO's read blocks for good; a loaded CI runner took over 30 s for a window
		require.FailNow(t, "the window stalled on the FIFO")
	}
	require.FileExists(t, fifo, "no regular file: left alone")
	gate, lock := repo.repositories.CollectionFiles(repo.project)
	require.True(t, lockedBy(t, gate, syscall.LOCK_EX))
	require.True(t, lockedBy(t, lock, syscall.LOCK_EX))
}

// endWatcher runs git and notes the window's end it sees while the repack runs.
type endWatcher struct {
	process.Exec
	repositories *git.Repositories
	project      uuid.UUID
	seen         time.Time
}

func (w *endWatcher) Run(ctx context.Context, invocation process.Invocation) (process.Result, error) {
	if slices.Contains(invocation.Arguments, "repack") {
		w.seen, _ = w.repositories.WindowEnd(w.project)
	}
	return w.Exec.Run(ctx, invocation)
}

// A window of its own whose repository grew during the drain moves the end it promised later once,
// from the measure under the exclusive lock, and collects (B117).
func TestAWindowOfItsOwnMovesItsEndOnce(t *testing.T) {
	t.Parallel()
	watcher := &endWatcher{project: uuid.Must(uuid.NewV7())}
	repositories, err := git.New(&git.Options{Runner: watcher, Program: "git", DataDirectory: t.TempDir(), MaximumPackBytes: 64 << 20})
	require.NoError(t, err)
	watcher.repositories = repositories
	require.NoError(t, repositories.Prepare())
	require.NoError(t, repositories.Ensure(t.Context(), watcher.project))
	calls := 0
	grown := func(int64) time.Duration {
		calls++
		if calls == 1 {
			return time.Minute
		}
		return time.Hour
	}
	began := time.Now()
	collected := repositories.Collect(t.Context(), watcher.project, model.CollectOptions{MayMoveEnd: true, Drain: time.Second, Bound: grown, Admit: admitted})
	require.Equal(t, model.CollectionCollected, collected.Result, collected.Reason)
	require.False(t, watcher.seen.Before(began.Add(time.Hour)), "the end moved past the grown bound: %s", watcher.seen)
}

// slowRunner runs git, each `for-each-ref` and `count-objects` after a delay that honours the
// command's context.
type slowRunner struct {
	process.Exec
	delay time.Duration
}

func (s slowRunner) Run(ctx context.Context, invocation process.Invocation) (process.Result, error) {
	if slices.Contains(invocation.Arguments, "for-each-ref") || slices.Contains(invocation.Arguments, "count-objects") {
		select {
		case <-time.After(s.delay):
		case <-ctx.Done():
			return process.Result{}, ctx.Err()
		}
	}
	return s.Exec.Run(ctx, invocation)
}

// Each check before a window has a bound of its own: checks that take longer together than one
// bound still collect (B117).
func TestTheChecksBeforeAWindowAreBoundedEachOnItsOwn(t *testing.T) {
	t.Parallel()
	repositories, err := git.New(&git.Options{Runner: slowRunner{delay: 4 * time.Second}, Program: "git", DataDirectory: t.TempDir(), MaximumPackBytes: 64 << 20})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	repositories.ShortenCheckWait(7 * time.Second)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	caller := newCheckout(t)
	caller.write("kept", "kept")
	commit := caller.commit(caller.tree())
	caller.git("push", "--quiet", repositories.Path(project), commit+":refs/bases/"+uuid.Must(uuid.NewV7()).String())
	collected := repositories.Collect(t.Context(), project, model.CollectOptions{Drain: time.Second, Bound: generous, Admit: admitted})
	require.Equal(t, model.CollectionCollected, collected.Result, "4 s + 4 s of checks, each within its 7 s: %v", collected.Reason)
}

// The cleanup checks its context per file, not per quarantine: a quarantine of many files stops
// at the end the window promised, the rest left for the next window (B117).
func TestTheCleanupOfALargeQuarantineStopsAtItsEnd(t *testing.T) {
	t.Parallel()
	repo := newCollection(t)
	quarantine := filepath.Join(repo.path, "objects", "tmp_objdir-incoming-large")
	require.NoError(t, os.MkdirAll(filepath.Join(quarantine, "pack"), 0o750))
	for index := range 30000 {
		require.NoError(t, os.WriteFile(filepath.Join(quarantine, fmt.Sprintf("%05d", index)), nil, 0o600))
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	began := time.Now()
	err := git.RemoveLeftovers(ctx, repo.path)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(began), 500*time.Millisecond, "stopped within moments of its end")
	require.DirExists(t, quarantine, "the rest stays for the next window")

	require.NoError(t, git.RemoveLeftovers(t.Context(), repo.path))
	require.NoDirExists(t, quarantine, "the next window removes it")
}

// reshufflingDirectory is an open directory whose reads after its first skip an entry, as a file
// system that reorders a directory while its entries are removed may (golang/go#20841).
type reshufflingDirectory struct {
	*os.File
	reads int
}

func (r *reshufflingDirectory) ReadDir(count int) ([]os.DirEntry, error) {
	entries, err := r.File.ReadDir(count)
	if r.reads++; r.reads > 1 && len(entries) > 0 {
		entries = entries[1:]
	}
	return entries, err
}

// The removal of a leftover reads its directory from the start for every batch: on a file system
// that reorders a directory as its entries go, reading on would skip some, and the directory
// would not be empty when it is removed (B117).
func TestALeftoverIsRemovedWholeWhenItsDirectoryReorders(t *testing.T) {
	t.Parallel()
	repo := newCollection(t)
	quarantine := filepath.Join(repo.path, "objects", "tmp_objdir-incoming-reordered")
	require.NoError(t, os.MkdirAll(quarantine, 0o750))
	for index := range 1000 { // four batches
		require.NoError(t, os.WriteFile(filepath.Join(quarantine, fmt.Sprintf("%04d", index)), nil, 0o600))
	}
	reshuffling := func(path string) (git.DirectoryReader, error) {
		file, err := os.Open(path) //nolint:gosec // G304: the test's own repository
		if err != nil {
			return nil, err
		}
		return &reshufflingDirectory{File: file}, nil
	}

	require.NoError(t, git.RemoveLeftoversOpening(t.Context(), repo.path, reshuffling))
	require.NoDirExists(t, quarantine, "every entry went, none skipped")
}

func TestAPackWithoutItsIndexPastTheGraceIsALeftover(t *testing.T) {
	t.Parallel()
	repo := newCollection(t)
	packs := filepath.Join(repo.path, "objects", "pack")
	old, young := filepath.Join(packs, "pack-old.pack"), filepath.Join(packs, "pack-young.pack")
	for _, path := range []string{old, filepath.Join(packs, "pack-old.rev"), young} {
		require.NoError(t, os.WriteFile(path, []byte("PACK"), 0o600))
	}
	past := time.Now().Add(-3 * time.Hour)
	require.NoError(t, os.Chtimes(old, past, past))

	require.NoError(t, git.RemoveLeftovers(t.Context(), repo.path))

	require.NoFileExists(t, old, "an import that died between the pack's link and its index's (B111)")
	require.NoFileExists(t, filepath.Join(packs, "pack-old.rev"))
	require.FileExists(t, young, "within the grace: a pack whose index may still come")
}
