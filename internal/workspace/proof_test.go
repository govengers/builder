//go:build proof

package workspace_test

// Proof 5 of B99, again with W9a's exact-list apply: the apply's time at 171, 5 000 and 50 000
// files with 1 and 100 changed files, its medians and worst, each step apart. Built by `just
// proof-apply` into a test binary that runs on the deployed host, on the disk the agent's data
// directory lives on:
//
//	PROOF_DIRECTORY=/path/on/the/data/disk ./proof-apply.test -test.run TestProofFiveApply -test.v -test.timeout 2h
//
// PROOF_FILES and PROOF_CHANGED (comma-separated) and PROOF_REPEATS (default 21) change the grid.
// Both paths are measured: a default branch's base, and a snapshot base (B91), whose `.git` is
// made again with every object of the run's tree.

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/workspace"
)

func TestProofFiveApply(t *testing.T) {
	files := integers(t, "PROOF_FILES", "171,5000,50000")
	changes := integers(t, "PROOF_CHANGED", "1,100")
	repeats := integers(t, "PROOF_REPEATS", "21")[0]
	parent := os.Getenv("PROOF_DIRECTORY")
	if parent == "" {
		parent = t.TempDir()
	}
	fmt.Printf("%-9s %8s %8s %8s %10s %10s %10s %10s %10s %10s\n", "path", "files", "changed", "samples", "median", "worst", "check", "objects", "write", "prove")
	for _, snapshotBase := range []bool{false, true} {
		for _, count := range files {
			for _, changed := range changes {
				if changed > count {
					continue
				}
				directory, err := os.MkdirTemp(parent, "proof-apply-")
				require.NoError(t, err)
				samples := measure(t, directory, grid{count: count, changed: changed, repeats: repeats, snapshotBase: snapshotBase})
				require.NoError(t, os.RemoveAll(directory))
				report(snapshotBase, count, changed, samples)
			}
		}
	}
}

// grid is one cell of the proof: the tree's files, the files each apply changes, the applies, and
// the path.
type grid struct {
	count, changed, repeats int
	snapshotBase            bool
}

// measure prepares a workspace at a base of count files and applies, repeats times, the tree with
// changed files changed and the base again, alternately: every apply changes changed files.
func measure(t *testing.T, directory string, cell grid) []workspace.Applied {
	t.Helper()
	count, changed, repeats := cell.count, cell.changed, cell.repeats
	repository := filepath.Join(directory, "store")
	require.NoError(t, os.MkdirAll(repository, 0o750))
	runGit(t, repository, nil, "", "init", "--quiet", "--bare")
	runGit(t, repository, nil, syntheticTree(count, 0, 0), "fast-import", "--quiet")
	baseCommit := runGit(t, repository, nil, "", "rev-parse", "refs/heads/base")
	runGit(t, repository, nil, syntheticTree(count, changed, 1), "fast-import", "--quiet")
	changedCommit := runGit(t, repository, nil, "", "rev-parse", "refs/heads/changed")
	tree := func(commit string) string { return runGit(t, repository, nil, "", "rev-parse", commit+"^{tree}") }
	workspaces, err := workspace.New(&workspace.Options{Home: t.TempDir(), MaximumEntries: 400_000})
	require.NoError(t, err)
	target := filepath.Join(directory, "workspace")
	require.NoError(t, workspaces.Prepare(t.Context(), workspace.Preparation{Source: repository, Directory: target, Tree: tree(baseCommit), Commit: baseCommit}))
	from, to := baseCommit, changedCommit
	samples := make([]workspace.Applied, 0, repeats)
	for range repeats {
		applied, err := workspaces.Apply(t.Context(), workspace.Application{Source: repository, Directory: target, Base: tree(from), Tree: tree(to), Commit: to, SnapshotBase: cell.snapshotBase})
		require.NoError(t, err)
		samples = append(samples, applied)
		from, to = to, from
	}
	return samples
}

// syntheticTree is a fast-import stream of one commit on refs/heads/base (generation 0) or
// refs/heads/changed: count files of about 2 KiB in directories of 100, the first changed of them
// with other content of the same size.
func syntheticTree(count, changed, generation int) string {
	var stream strings.Builder
	branch := "base"
	if generation > 0 {
		branch = "changed"
	}
	fmt.Fprintf(&stream, "commit refs/heads/%s\ncommitter proof <proof@example.com> 0 +0000\ndata 5\nproof\n", branch)
	for index := range count {
		version := 0
		if index < changed {
			version = generation
		}
		content := fmt.Sprintf("file %d version %d\n%s", index, version, strings.Repeat("x", 2000))
		fmt.Fprintf(&stream, "M 100644 inline dir%04d/file%06d.txt\ndata %d\n%s\n", index/100, index, len(content), content)
	}
	return stream.String()
}

func report(snapshotBase bool, count, changed int, samples []workspace.Applied) {
	path := "default"
	if snapshotBase {
		path = "snapshot"
	}
	total := func(applied workspace.Applied) time.Duration {
		return applied.Steps.Check + applied.Steps.Objects + applied.Steps.Write + applied.Steps.Prove
	}
	median := func(of func(workspace.Applied) time.Duration) time.Duration {
		values := make([]time.Duration, 0, len(samples))
		for _, sample := range samples {
			values = append(values, of(sample))
		}
		slices.Sort(values)
		return values[len(values)/2]
	}
	worst := time.Duration(0)
	for _, sample := range samples {
		worst = max(worst, total(sample))
	}
	milliseconds := func(duration time.Duration) string {
		return fmt.Sprintf("%.1fms", float64(duration.Microseconds())/1000)
	}
	fmt.Printf("%-9s %8d %8d %8d %10s %10s %10s %10s %10s %10s\n", path, count, changed, len(samples),
		milliseconds(median(total)), milliseconds(worst),
		milliseconds(median(func(a workspace.Applied) time.Duration { return a.Steps.Check })),
		milliseconds(median(func(a workspace.Applied) time.Duration { return a.Steps.Objects })),
		milliseconds(median(func(a workspace.Applied) time.Duration { return a.Steps.Write })),
		milliseconds(median(func(a workspace.Applied) time.Duration { return a.Steps.Prove })))
}

func integers(t *testing.T, name, fallback string) []int {
	t.Helper()
	text := os.Getenv(name)
	if text == "" {
		text = fallback
	}
	var values []int
	for field := range strings.SplitSeq(text, ",") {
		value, err := strconv.Atoi(strings.TrimSpace(field))
		require.NoError(t, err, "%s=%s", name, text)
		require.Positive(t, value, "%s=%s", name, text)
		values = append(values, value)
	}
	return values
}
