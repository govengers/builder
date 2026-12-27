package workspace_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/workspace"
)

func TestAPreparedWorkspaceEqualsAFullCheckoutOfRandomTrees(t *testing.T) {
	t.Parallel()
	for seed := range uint64(8) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			source := newSource(t, "sha1")
			commit := source.commit(randomTree(rand.New(rand.NewPCG(seed, 7))), "") //nolint:gosec // G404: a test's reproducible trees
			tree := source.git("rev-parse", commit+"^{tree}")
			directory := filepath.Join(t.TempDir(), "workspace")

			require.NoError(t, newWorkspaces(t).Prepare(t.Context(), workspace.Preparation{Source: source.gitDirectory(), Directory: directory, Tree: tree, Commit: commit}))

			checkout := source.checkout(commit)
			requireSameFiles(t, checkout, directory)
			requireTimesFromIDs(t, source, tree, directory)
			require.Empty(t, gitIn(t, directory, "status", "--porcelain", "--untracked-files=all"), "git status is clean")
			require.Equal(t, commit, gitIn(t, directory, "rev-parse", "HEAD"))
		})
	}
}

// The agent's sandbox mounts the workspace's directory while it is prepared, so the preparation
// writes into that directory and never puts another in its place.
func TestAWorkspaceIsWrittenIntoTheDirectoryItWasGiven(t *testing.T) {
	t.Parallel()
	source := newSource(t, "sha1")
	commit := source.commit(map[string]string{"a.txt": "a\n"}, "")
	directory := t.TempDir()
	before, err := os.Stat(directory)
	require.NoError(t, err)

	require.NoError(t, newWorkspaces(t).Prepare(t.Context(), workspace.Preparation{Source: source.gitDirectory(), Directory: directory, Tree: source.git("rev-parse", commit+"^{tree}"), Commit: commit}))

	after, err := os.Stat(directory)
	require.NoError(t, err)
	require.True(t, os.SameFile(before, after))
}

func TestAPreparedWorkspaceHoldsTheBlobsBytesExactly(t *testing.T) {
	t.Parallel()
	source := newSource(t, "sha1")
	commit := source.commit(map[string]string{
		".gitattributes": "* text eol=crlf\n*.txt ident\n",
		"unix.txt":       "one\ntwo\n$Id$\n",
		"windows.txt":    "one\r\ntwo\r\n",
	}, "")
	directory := filepath.Join(t.TempDir(), "workspace")

	require.NoError(t, newWorkspaces(t).Prepare(t.Context(), workspace.Preparation{Source: source.gitDirectory(), Directory: directory, Tree: source.git("rev-parse", commit+"^{tree}"), Commit: commit}))

	for name, content := range map[string]string{"unix.txt": "one\ntwo\n$Id$\n", "windows.txt": "one\r\ntwo\r\n"} {
		written, err := os.ReadFile(filepath.Join(directory, name)) //nolint:gosec // G304: a test's own workspace
		require.NoError(t, err)
		require.Equal(t, content, string(written), "no attribute, end-of-line or ident transformation (B69)")
	}
}

func TestHeadIsDetachedAtTheCommitWhichTheWorkspaceHolds(t *testing.T) {
	t.Parallel()
	source := newSource(t, "sha1")
	first := source.commit(map[string]string{"a.txt": "first\n"}, "")
	second := source.commit(map[string]string{"a.txt": "second\n"}, first)
	for name, commit := range map[string]string{"a root commit": first, "a commit with a parent": second} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			directory := filepath.Join(t.TempDir(), "workspace")

			require.NoError(t, newWorkspaces(t).Prepare(t.Context(), workspace.Preparation{Source: source.gitDirectory(), Directory: directory, Tree: source.git("rev-parse", commit+"^{tree}"), Commit: commit}))

			require.Equal(t, commit, gitIn(t, directory, "rev-parse", "HEAD"))
			require.Equal(t, "HEAD", gitIn(t, directory, "rev-parse", "--abbrev-ref", "HEAD"), "detached")
			require.Equal(t, "commit", gitIn(t, directory, "cat-file", "-t", "HEAD"), "the workspace's .git holds the commit")
			shallow, err := os.ReadFile(filepath.Join(directory, ".git", "shallow")) //nolint:gosec // G304: a test's own workspace
			if commit == first {
				require.ErrorIs(t, err, os.ErrNotExist, "a root commit is no shallow one")
				return
			}
			require.NoError(t, err)
			require.Equal(t, commit+"\n", string(shallow), "its parent is named missing, not looked for")
			require.Equal(t, commit, gitIn(t, directory, "log", "--format=%H"), "the history ends at the commit")
		})
	}
}

func TestASHA256TreeIsPrepared(t *testing.T) {
	t.Parallel()
	source := newSource(t, "sha256")
	commit := source.commit(map[string]string{"a.txt": "a\n", "dir/b.txt": "b\n", "link": "->a.txt"}, "")
	tree := source.git("rev-parse", commit+"^{tree}")
	require.Len(t, tree, 64)
	directory := filepath.Join(t.TempDir(), "workspace")

	require.NoError(t, newWorkspaces(t).Prepare(t.Context(), workspace.Preparation{Source: source.gitDirectory(), Directory: directory, Tree: tree, Commit: commit}))

	requireSameFiles(t, source.checkout(commit), directory)
	require.Empty(t, gitIn(t, directory, "status", "--porcelain"))
}

func TestASymlinkThatLeadsOutIsWrittenAsALinkAndNotFollowed(t *testing.T) {
	t.Parallel()
	outside := t.TempDir()
	source := newSource(t, "sha1")
	commit := source.commit(map[string]string{"out": "->" + outside, "up": "->../../..", "a.txt": "a\n"}, "")
	directory := filepath.Join(t.TempDir(), "workspace")

	require.NoError(t, newWorkspaces(t).Prepare(t.Context(), workspace.Preparation{Source: source.gitDirectory(), Directory: directory, Tree: source.git("rev-parse", commit+"^{tree}"), Commit: commit}))

	target, err := os.Readlink(filepath.Join(directory, "out"))
	require.NoError(t, err)
	require.Equal(t, outside, target)
	listing, err := os.ReadDir(outside)
	require.NoError(t, err)
	require.Empty(t, listing, "nothing was written through the link")
}

func TestATreeNoWorkspaceCanHoldIsTheTreesFault(t *testing.T) {
	t.Parallel()
	source := newSource(t, "sha1")
	blob := source.gitInput("hello\n", "hash-object", "-w", "--stdin")
	deep := blob
	mode, kind := "100644", "blob"
	for range 20 { // 20 nested names of 250 bytes: a path of more than 4096 bytes
		deep = source.gitInput(fmt.Sprintf("%s %s %s\t%s\n", mode, kind, deep, strings.Repeat("d", 250)), "mktree")
		mode, kind = "040000", "tree"
	}
	for name, tree := range map[string]string{
		"a name over 255 bytes": source.gitInput("100644 blob "+blob+"\t"+strings.Repeat("n", 256)+"\n", "mktree"),
		"a path over 4096":      deep,
		"a .git component":      source.gitInput("100644 blob "+blob+"\t.git\n", "mktree"),
		"a .GIT component":      source.gitInput("040000 tree "+source.gitInput("100644 blob "+blob+"\tconfig\n", "mktree")+"\t.GIT\n", "mktree"),
		"a submodule":           source.gitInput("160000 commit "+source.commit(map[string]string{"x": "x\n"}, "")+"\tmodule\n", "mktree"),
		"a link to nothing":     source.gitInput("120000 blob "+source.gitInput("", "hash-object", "-w", "--stdin")+"\tlink\n", "mktree"),
		"a link with a NUL":     source.gitInput("120000 blob "+source.gitInput("a\x00b", "hash-object", "-w", "--stdin")+"\tlink\n", "mktree"),
		"a link of 4096 bytes":  source.gitInput("120000 blob "+source.gitInput(strings.Repeat("l", 4096), "hash-object", "-w", "--stdin")+"\tlink\n", "mktree"),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			commit := source.git("commit-tree", tree, "-m", "bad")

			err := newWorkspaces(t).Prepare(t.Context(), workspace.Preparation{Source: source.gitDirectory(), Directory: filepath.Join(t.TempDir(), "workspace"), Tree: tree, Commit: commit})

			require.ErrorIs(t, err, workspace.ErrTree)
		})
	}
}

func TestAWorkspaceThatHoldsAnythingIsRefused(t *testing.T) {
	t.Parallel()
	source := newSource(t, "sha1")
	commit := source.commit(map[string]string{"a.txt": "a\n"}, "")
	directory := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(directory, "left"), nil, 0o600))

	err := newWorkspaces(t).Prepare(t.Context(), workspace.Preparation{Source: source.gitDirectory(), Directory: directory, Tree: source.git("rev-parse", commit+"^{tree}"), Commit: commit})

	require.ErrorContains(t, err, "is not empty")
	require.NotErrorIs(t, err, workspace.ErrTree, "the pool's failure, not the tree's")
}

func TestAMissingObjectFailsThePreparation(t *testing.T) {
	t.Parallel()
	source := newSource(t, "sha1")
	commit := source.commit(map[string]string{"a.txt": "a\n"}, "")
	other := newSource(t, "sha1")

	err := newWorkspaces(t).Prepare(t.Context(), workspace.Preparation{Source: other.gitDirectory(), Directory: filepath.Join(t.TempDir(), "workspace"), Tree: source.git("rev-parse", commit+"^{tree}"), Commit: commit})

	require.Error(t, err)
	require.NotErrorIs(t, err, workspace.ErrTree)
}

func TestTheTimeOfAnEntryComesFromItsObjectID(t *testing.T) {
	t.Parallel()
	for id, expected := range map[string]time.Time{
		// The first 30 bits are seconds after 01.01.1990, the next 30 nanoseconds modulo 10^9.
		"0000000000000000000000000000000000000000": time.Unix(631152000, 0),
		"0000000400000000000000000000000000000000": time.Unix(631152001, 0),         // bit 30 from the top: 1 s
		"0000000000000010000000000000000000000000": time.Unix(631152000, 1),         // bit 60 from the top: 1 ns
		"0000000200000000000000000000000000000000": time.Unix(631152000, 536870912), // bit 31: 2^29 ns
		"0000000000000008000000000000000000000000": time.Unix(631152000, 0),         // bit 61 is in neither field
		"ffffffffffffffff000000000000000000000000": time.Unix(631152000+1073741823, 1073741823%1_000_000_000),
	} {
		modified, err := workspace.TimeOf(id)
		require.NoError(t, err)
		require.True(t, expected.Equal(modified), "%s: %s, not %s", id, modified, expected)
	}
}

// A file changed behind the writer is a mismatch with the very tree the workspace's .git holds:
// the index's tree differs from it and git finds the difference (the check a real mismatch meets).
func TestAFileChangedBehindTheWriterIsAMismatch(t *testing.T) {
	t.Parallel()
	source := newSource(t, "sha1")
	commit := source.commit(map[string]string{"a.txt": "a\n", "b.txt": "b\n"}, "")
	tree := source.git("rev-parse", commit+"^{tree}")
	directory := filepath.Join(t.TempDir(), "workspace")
	require.NoError(t, newWorkspaces(t).Prepare(t.Context(), workspace.Preparation{Source: source.gitDirectory(), Directory: directory, Tree: tree, Commit: commit}))
	require.NoError(t, os.WriteFile(filepath.Join(directory, "a.txt"), []byte("changed\n"), 0o644)) //nolint:gosec // G306: as the writer writes it

	err := workspace.ProveEqual(t.Context(), newWorkspaces(t), directory, tree, []string{"a.txt"})

	require.ErrorIs(t, err, workspace.ErrMismatch)
}

// A tree the workspace's .git does not hold is a mismatch before any comparison.
func TestAWorkspaceThatDiffersFromItsIndexIsAMismatch(t *testing.T) {
	t.Parallel()
	source := newSource(t, "sha1")
	commit := source.commit(map[string]string{"a.txt": "a\n"}, "")
	tree := source.git("rev-parse", commit+"^{tree}")
	other := source.git("rev-parse", source.commit(map[string]string{"a.txt": "b\n"}, "")+"^{tree}")
	directory := filepath.Join(t.TempDir(), "workspace")
	require.NoError(t, newWorkspaces(t).Prepare(t.Context(), workspace.Preparation{Source: source.gitDirectory(), Directory: directory, Tree: tree, Commit: commit}))

	err := workspace.ProveEqual(t.Context(), newWorkspaces(t), directory, other, []string{"a.txt"})

	require.ErrorIs(t, err, workspace.ErrMismatch)
}

// testBounds are the tests' bounds of a workspace: B71's default files, bytes no test reaches.
func testBounds() model.TreeBounds {
	return model.TreeBounds{MaximumFiles: 200_000, MaximumBytes: 1 << 40}
}

func newWorkspaces(t *testing.T) *workspace.Workspaces {
	t.Helper()
	created, err := workspace.New(&workspace.Options{Home: t.TempDir(), Bounds: testBounds()})
	require.NoError(t, err)
	return created
}

// source is a test's object store: a repository whose commits the tests write file by file.
type source struct {
	t         *testing.T
	directory string
}

func newSource(t *testing.T, objectFormat string) *source {
	t.Helper()
	created := &source{t: t, directory: t.TempDir()}
	created.git("init", "--quiet", "--object-format="+objectFormat)
	return created
}

func (s *source) gitDirectory() string { return filepath.Join(s.directory, ".git") }

// commit writes a commit of exactly files (a value "->target" is a symlink, a name ending in
// "*" an executable without the star) through a temporary index, and answers its id.
func (s *source) commit(files map[string]string, parent string) string {
	s.t.Helper()
	index := filepath.Join(s.t.TempDir(), "index")
	var listing strings.Builder
	for name, content := range files {
		mode := "100644"
		switch {
		case strings.HasPrefix(content, "->"):
			mode, content = "120000", strings.TrimPrefix(content, "->")
		case strings.HasSuffix(name, "*"):
			mode, name = "100755", strings.TrimSuffix(name, "*")
		}
		blob := s.gitInput(content, "hash-object", "-w", "--stdin")
		fmt.Fprintf(&listing, "%s %s\t%s\n", mode, blob, name)
	}
	s.gitWith([]string{"GIT_INDEX_FILE=" + index}, listing.String(), "update-index", "--add", "--index-info")
	tree := s.gitWith([]string{"GIT_INDEX_FILE=" + index}, "", "write-tree")
	arguments := []string{"commit-tree", tree, "-m", "test"}
	if parent != "" {
		arguments = append(arguments, "-p", parent)
	}
	return s.git(arguments...)
}

// checkout is a full `git checkout` of the commit into a directory of its own.
func (s *source) checkout(commit string) string {
	s.t.Helper()
	directory := s.t.TempDir()
	s.gitWith([]string{"GIT_WORK_TREE=" + directory, "GIT_INDEX_FILE=" + filepath.Join(s.t.TempDir(), "index")}, "", "checkout", "--quiet", "--force", commit, "--", ".")
	return directory
}

func (s *source) git(arguments ...string) string {
	s.t.Helper()
	return s.gitWith(nil, "", arguments...)
}

func (s *source) gitInput(input string, arguments ...string) string {
	s.t.Helper()
	return s.gitWith(nil, input, arguments...)
}

func (s *source) gitWith(environment []string, input string, arguments ...string) string {
	s.t.Helper()
	return runGit(s.t, s.directory, environment, input, arguments...)
}

func gitIn(t *testing.T, directory string, arguments ...string) string {
	t.Helper()
	return runGit(t, directory, nil, "", arguments...)
}

func runGit(t *testing.T, directory string, environment []string, input string, arguments ...string) string {
	t.Helper()
	command := exec.CommandContext(context.WithoutCancel(t.Context()), "git", append([]string{"-c", "core.autocrlf=false", "-c", "user.name=test", "-c", "user.email=test@example.com"}, arguments...)...)
	command.Dir = directory
	command.Env = append(os.Environ(), append([]string{"GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=" + os.DevNull}, environment...)...)
	command.Stdin = strings.NewReader(input)
	var stderr bytes.Buffer
	command.Stderr = &stderr
	output, err := command.Output()
	require.NoError(t, err, "git %v: %s", arguments, stderr.String())
	return strings.TrimSpace(string(output))
}

// randomTree is a tree of files, executables, symlinks (inside and outside the tree), empty and
// binary files, CRLF text and nested directories, with names that differ in more than case.
func randomTree(random *rand.Rand) map[string]string {
	files := map[string]string{}
	directories := []string{""}
	for index := range 40 + random.IntN(40) {
		parent := directories[random.IntN(len(directories))]
		name := fmt.Sprintf("%sentry %d", parent, index)
		switch random.IntN(8) {
		case 0:
			directories = append(directories, name+"/")
			files[name+"/keep"] = ""
		case 1:
			files[name+"*"] = "#!/bin/sh\necho " + name + "\n"
		case 2:
			files[name] = "->" + []string{"../outside", "entry 0", "/absolute/path", "missing"}[random.IntN(4)]
		case 3:
			content := make([]byte, 8*(1+random.IntN(512)))
			for position := 0; position < len(content); position += 8 {
				binary.BigEndian.PutUint64(content[position:], random.Uint64())
			}
			files[name] = string(content)
		case 4:
			files[name] = "line\r\nwith crlf\r\n"
		default:
			files[name] = strings.Repeat(name+"\n", random.IntN(50))
		}
	}
	return files
}

// requireSameFiles compares two directories but their .git: every path's kind, mode, bytes and
// link target.
func requireSameFiles(t *testing.T, expected, actual string) {
	t.Helper()
	require.Equal(t, describe(t, expected), describe(t, actual))
}

func describe(t *testing.T, root string) map[string]string {
	t.Helper()
	described := map[string]string{}
	require.NoError(t, filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		require.NoError(t, err)
		relative, err := filepath.Rel(root, path)
		require.NoError(t, err)
		if relative == ".git" {
			return filepath.SkipDir
		}
		information, err := os.Lstat(path)
		require.NoError(t, err)
		switch {
		case information.Mode()&fs.ModeSymlink != 0:
			target, err := os.Readlink(path)
			require.NoError(t, err)
			described[relative] = "link " + target
		case entry.IsDir():
			described[relative] = "directory"
		default:
			content, err := os.ReadFile(path) //nolint:gosec // G304: a test's own directory
			require.NoError(t, err)
			described[relative] = fmt.Sprintf("file %o %x", information.Mode().Perm()&0o111, content)
		}
		return nil
	}))
	return described
}

// requireTimesFromIDs requires every file's and directory's time to be the one its object id
// gives (B92).
func requireTimesFromIDs(t *testing.T, source *source, tree, directory string) {
	t.Helper()
	for line := range strings.SplitSeq(source.git("ls-tree", "-r", "-t", "--full-tree", tree), "\n") {
		header, path, _ := strings.Cut(line, "\t")
		fields := strings.Fields(header)
		expected, err := workspace.TimeOf(fields[2])
		require.NoError(t, err)
		information, err := os.Lstat(filepath.Join(directory, path))
		require.NoError(t, err)
		require.True(t, expected.Equal(information.ModTime()), "%s: %s, not %s", path, information.ModTime(), expected)
	}
	expected, err := workspace.TimeOf(tree)
	require.NoError(t, err)
	information, err := os.Stat(directory)
	require.NoError(t, err)
	require.True(t, expected.Equal(information.ModTime()), "the workspace itself has its tree's time")
}

func (s *source) treeOf(commit string) string {
	s.t.Helper()
	return s.git("rev-parse", commit+"^{tree}")
}

// A link's target is its file's content, and the failure's text goes to the agent's log.
func TestAFailingLinkNamesItsPathAndNotItsTarget(t *testing.T) {
	t.Parallel()
	source := newSource(t, "sha1")
	commit := source.commit(map[string]string{"way": "->the-content-of-the-file"}, "")
	directory := filepath.Join(t.TempDir(), "workspace")
	workspaces := newWorkspaces(t)
	workspace.BeforeWriting(workspaces, func(path string) {
		require.NoError(t, os.WriteFile(filepath.Join(directory, path), nil, 0o600))
	})

	err := workspaces.Prepare(t.Context(), workspace.Preparation{Source: source.gitDirectory(), Directory: directory, Tree: source.git("rev-parse", commit+"^{tree}"), Commit: commit})

	require.ErrorIs(t, err, fs.ErrExist)
	require.ErrorContains(t, err, "workspace: create the link way: ")
	require.NotContains(t, err.Error(), "the-content-of-the-file")
}
