package git_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/process"
)

// The files of one cut are gone before the next begins, and none is left after the call (B141).
func TestCutHoldsTheFilesOfOneCutAtATime(t *testing.T) {
	t.Parallel()
	data := t.TempDir()
	repositories, err := git.New(&git.Options{Runner: process.Exec{}, Program: "git", DataDirectory: data, MaximumPackBytes: 1 << 20})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	plumb := func(stdin string, arguments ...string) string {
		command := exec.CommandContext(context.WithoutCancel(t.Context()), "git", append([]string{"-C", repositories.Path(project)}, arguments...)...)
		command.Stdin = strings.NewReader(stdin)
		output, err := command.Output()
		require.NoError(t, err, arguments)
		return strings.TrimSpace(string(output))
	}
	blob := plumb("same", "hash-object", "-w", "--stdin")
	tree := plumb(fmt.Sprintf("100644 blob %s\ta\n", blob), "mktree")
	var held [2][]string
	keep := func(part int) func(string) bool {
		return func(string) bool {
			directories, err := filepath.Glob(filepath.Join(data, "cuts", "*", "[0-9]*"))
			require.NoError(t, err)
			for _, directory := range directories {
				held[part] = append(held[part], filepath.Base(directory))
			}
			return true
		}
	}

	_, err = repositories.Cut(t.Context(), project, tree, []func(string) bool{keep(0), keep(1)})
	require.NoError(t, err)

	require.Equal(t, [2][]string{{"0"}, {"1"}}, held)
	left, err := os.ReadDir(filepath.Join(data, "cuts"))
	require.NoError(t, err)
	require.Empty(t, left)
}

// A tree whose listing is many megabytes is cut whole, its last file too, each cut from one
// reading (B141).
func TestCutReadsAListingPastAnyCapturedOutput(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	index := filepath.Join(t.TempDir(), "index")
	plumb := func(stdin string, arguments ...string) string {
		command := exec.CommandContext(context.WithoutCancel(t.Context()), "git", append([]string{"-C", repositories.Path(project)}, arguments...)...)
		command.Env = append(os.Environ(), "GIT_INDEX_FILE="+index)
		command.Stdin = strings.NewReader(stdin)
		output, err := command.Output()
		require.NoError(t, err, arguments)
		return strings.TrimSpace(string(output))
	}
	// 20,000 records of 260 bytes: over 5 MiB
	const files = 20_000
	tree := func(last string) string {
		blob := plumb("same", "hash-object", "-w", "--stdin")
		var entries strings.Builder
		for number := range files {
			fmt.Fprintf(&entries, "100644 %s\tsrc/%s-%05d\n", blob, strings.Repeat("n", 200), number)
		}
		fmt.Fprintf(&entries, "100644 %s\tsrc/zzz\n", plumb(last, "hash-object", "-w", "--stdin"))
		fmt.Fprintf(&entries, "100644 %s\toutside\n", blob)
		require.NoError(t, os.RemoveAll(index))
		plumb(entries.String(), "update-index", "--index-info")
		return plumb("", "write-tree")
	}
	source := func(name string) bool { return strings.HasPrefix(name, "src/") }
	outside := func(name string) bool { return name == "outside" }

	one, err := repositories.Cut(t.Context(), project, tree("one"), []func(string) bool{source, outside})
	require.NoError(t, err)
	two, err := repositories.Cut(t.Context(), project, tree("two"), []func(string) bool{source, outside})
	require.NoError(t, err)

	require.Equal(t, int64(files+1), one[0].Totals.Files)
	require.Equal(t, int64(files*4+3), one[0].Totals.Bytes)
	require.NotEqual(t, one[0].Snapshot.Tree, two[0].Snapshot.Tree, "the last file changed")
	require.Equal(t, int64(1), one[1].Totals.Files)
	require.Equal(t, one[1], two[1], "what one cut names did not change")
}

// One cut runs at a time, so the next waits and goes when its caller does; a caller that goes
// while entries are read ends the reading.
func TestACutWaitsItsTurnAndStopsWithItsCaller(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	plumb := func(stdin string, arguments ...string) string {
		command := exec.CommandContext(context.WithoutCancel(t.Context()), "git", append([]string{"-C", repositories.Path(project)}, arguments...)...)
		command.Stdin = strings.NewReader(stdin)
		output, err := command.Output()
		require.NoError(t, err, arguments)
		return strings.TrimSpace(string(output))
	}
	blob := plumb("same", "hash-object", "-w", "--stdin")
	tree := plumb(fmt.Sprintf("100644 blob %s\ta\n100644 blob %s\tb\n", blob, blob), "mktree")
	release := repositories.HoldCut()
	waiting, stopWaiting := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer stopWaiting()

	_, err := repositories.Cut(waiting, project, tree, []func(string) bool{func(string) bool { return true }})

	require.ErrorIs(t, err, context.DeadlineExceeded)
	release()
	reading, stop := context.WithCancel(t.Context())
	defer stop()
	read := 0
	_, err = repositories.Cut(reading, project, tree, []func(string) bool{func(string) bool {
		read++
		stop()
		return true
	}})
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, read, "no entry after the caller went")
}

// A cut that waits for its project's collection window holds no place: another project's cut runs
// meanwhile, and the waiting one once the window ends.
func TestACutWaitingForAWindowHoldsUpNoOtherProjects(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	collected, other := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	everything := []func(string) bool{func(string) bool { return true }}
	trees := map[uuid.UUID]string{}
	for _, project := range []uuid.UUID{collected, other} {
		require.NoError(t, repositories.Ensure(t.Context(), project))
		command := exec.CommandContext(t.Context(), "git", "-C", repositories.Path(project), "mktree")
		command.Stdin = strings.NewReader("")
		output, err := command.Output()
		require.NoError(t, err)
		trees[project] = strings.TrimSpace(string(output))
	}
	gatePath, _ := repositories.CollectionFiles(collected)
	gate, err := os.OpenFile(gatePath, os.O_RDWR, 0) //nolint:gosec // G304: the test's repository
	require.NoError(t, err)
	t.Cleanup(func() { _ = gate.Close() })
	require.NoError(t, syscall.Flock(int(gate.Fd()), syscall.LOCK_EX))
	waiting := make(chan error, 1)
	go func() {
		_, err := repositories.Cut(t.Context(), collected, trees[collected], everything)
		waiting <- err
	}()
	require.Eventually(t, func() bool { return repositories.CutsWaiting() == 1 }, time.Minute, 10*time.Millisecond)

	_, err = repositories.Cut(t.Context(), other, trees[other], everything)

	require.NoError(t, err)
	require.NoError(t, syscall.Flock(int(gate.Fd()), syscall.LOCK_UN))
	require.NoError(t, <-waiting)
}
