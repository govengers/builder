// Package snapshot turns the working tree of a repository into a commit without touching the
// repository's HEAD, index or working tree (B11, B67).
package snapshot

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/govengers/builder/internal/git"
)

// ErrSubmodule is a working tree that holds a submodule or an embedded repository (a gitlink),
// which a snapshot cannot carry (B67).
var ErrSubmodule = errors.New("the tree holds a submodule or an embedded git repository, which builder does not snapshot")

// The identity and time of every snapshot commit: fixed, so equal trees give equal commits
// (B67). The address is reserved (RFC 2606) and reaches nobody.
const (
	snapshotIdentity = "builder"
	snapshotEmail    = "snapshot@builder.invalid"
	snapshotDate     = "946684800 +0000"
	snapshotMessage  = "builder snapshot"
)

const gitlinkMode = "160000"

// Snapshot is the commit of a working tree: a commit without a parent whose tree is the working
// tree as `git add -A` sees it.
type Snapshot struct {
	Commit string
	Tree   string
}

// Take snapshots the working tree of the repository that holds directory. Its objects are
// written into the repository's object database; HEAD, the caller's index and the working tree
// stay untouched. A tree with a gitlink answers ErrSubmodule.
func Take(ctx context.Context, directory string) (Snapshot, error) {
	repository, err := locate(ctx, directory)
	if err != nil {
		return Snapshot{}, err
	}
	scratch, err := os.MkdirTemp("", "builder-snapshot-")
	if err != nil {
		return Snapshot{}, fmt.Errorf("snapshot: scratch directory: %w", err)
	}
	defer func() { _ = os.RemoveAll(scratch) }() // only our own scratch index lives there

	index := privateIndex{repository: repository, path: filepath.Join(scratch, "index")}
	if err := index.seedFromHead(ctx); err != nil {
		return Snapshot{}, err
	}
	if err := index.stageWorkingTree(ctx); err != nil {
		return Snapshot{}, err
	}
	if err := index.refuseGitlinks(ctx); err != nil {
		return Snapshot{}, err
	}
	tree, err := index.writeTree(ctx)
	if err != nil {
		return Snapshot{}, err
	}
	commit, err := index.commitTree(ctx, tree)
	if err != nil {
		return Snapshot{}, err
	}
	return Snapshot{Commit: commit, Tree: tree}, nil
}

// repository is a work tree as git resolves it from a directory inside it.
type repository struct {
	root       string
	index      string
	head       string
	hasCommits bool
}

func locate(ctx context.Context, directory string) (repository, error) {
	output, err := git.Run(ctx, git.Invocation{
		Directory:   directory,
		Arguments:   []string{"rev-parse", "--path-format=absolute", "--show-toplevel", "--git-path", "index"},
		Environment: callerEnvironment(),
	})
	if err != nil {
		return repository{}, fmt.Errorf("snapshot: %s is not inside the working tree of a git repository: %w", directory, err)
	}
	lines := strings.Split(strings.TrimSpace(string(output)), "\n")
	if len(lines) != 2 {
		return repository{}, fmt.Errorf("snapshot: unexpected answer of git rev-parse: %q", output)
	}
	located := repository{root: lines[0], index: lines[1]}
	head, err := git.Run(ctx, git.Invocation{
		Directory:   located.root,
		Arguments:   []string{"rev-parse", "--verify", "--quiet", "HEAD^{commit}"},
		Environment: callerEnvironment(),
	})
	var exitError *git.ExitError
	switch {
	case errors.As(err, &exitError) && exitError.ExitCode == 1:
		return located, nil // a repository without commits: the snapshot starts from an empty index
	case err != nil:
		return repository{}, fmt.Errorf("snapshot: resolve HEAD: %w", err)
	}
	located.head = strings.TrimSpace(string(head))
	located.hasCommits = true
	return located, nil
}

// privateIndex is the index of one snapshot, a file of its own (GIT_INDEX_FILE), never the
// caller's.
type privateIndex struct {
	repository repository
	path       string
}

// seedFromHead fills the private index with HEAD's tree. It starts from a copy of the caller's
// index so that `read-tree -m` keeps the stat data of every entry whose content equals HEAD's:
// `add -A` then hashes only the files that changed, not the whole tree.
func (i privateIndex) seedFromHead(ctx context.Context) error {
	if !i.repository.hasCommits {
		return nil
	}
	if err := copyFile(i.repository.index, i.path); err != nil {
		return fmt.Errorf("snapshot: copy the index: %w", err)
	}
	if _, err := i.git(ctx, "read-tree", "-m", i.repository.head); err == nil {
		return nil
	}
	// The caller's index cannot be merged (an unresolved conflict): seed without its stat data.
	if _, err := i.git(ctx, "read-tree", i.repository.head); err != nil {
		return fmt.Errorf("snapshot: read HEAD into the private index: %w", err)
	}
	return nil
}

func (i privateIndex) stageWorkingTree(ctx context.Context) error {
	if _, err := i.git(ctx, "add", "--all"); err != nil {
		return fmt.Errorf("snapshot: stage the working tree: %w", err)
	}
	return nil
}

func (i privateIndex) refuseGitlinks(ctx context.Context) error {
	output, err := i.git(ctx, "ls-files", "--stage", "-z")
	if err != nil {
		return fmt.Errorf("snapshot: list the private index: %w", err)
	}
	gitlinks := gitlinkPaths(output)
	if len(gitlinks) > 0 {
		return fmt.Errorf("snapshot: %s: %w", strings.Join(gitlinks, ", "), ErrSubmodule)
	}
	return nil
}

// gitlinkPaths answers the paths of the gitlink entries in `git ls-files --stage -z` output
// ("<mode> <object> <stage>\t<path>\0" per entry).
func gitlinkPaths(listing []byte) []string {
	var gitlinks []string
	scanner := bufio.NewScanner(bytes.NewReader(listing))
	scanner.Buffer(nil, 1<<20)
	scanner.Split(splitAtNul)
	for scanner.Scan() {
		entry := scanner.Text()
		if strings.HasPrefix(entry, gitlinkMode+" ") {
			_, path, _ := strings.Cut(entry, "\t")
			gitlinks = append(gitlinks, path)
		}
	}
	return gitlinks
}

func splitAtNul(data []byte, atEOF bool) (int, []byte, error) {
	if index := bytes.IndexByte(data, 0); index >= 0 {
		return index + 1, data[:index], nil
	}
	if atEOF && len(data) > 0 {
		return len(data), data, nil
	}
	return 0, nil, nil
}

func (i privateIndex) writeTree(ctx context.Context) (string, error) {
	output, err := i.git(ctx, "write-tree")
	if err != nil {
		return "", fmt.Errorf("snapshot: write the tree: %w", err)
	}
	return strings.TrimSpace(string(output)), nil
}

// commitTree writes the parentless commit of tree. Signing is switched off and the encoding
// fixed because either would make equal trees give different commits.
func (i privateIndex) commitTree(ctx context.Context, tree string) (string, error) {
	output, err := i.git(ctx, "-c", "i18n.commitEncoding=UTF-8", "commit-tree", "--no-gpg-sign", "-m", snapshotMessage, tree)
	if err != nil {
		return "", fmt.Errorf("snapshot: commit the tree: %w", err)
	}
	return strings.TrimSpace(string(output)), nil
}

func (i privateIndex) git(ctx context.Context, arguments ...string) ([]byte, error) {
	environment := append(callerEnvironment(),
		"GIT_INDEX_FILE="+i.path,
		"GIT_AUTHOR_NAME="+snapshotIdentity,
		"GIT_AUTHOR_EMAIL="+snapshotEmail,
		"GIT_AUTHOR_DATE="+snapshotDate,
		"GIT_COMMITTER_NAME="+snapshotIdentity,
		"GIT_COMMITTER_EMAIL="+snapshotEmail,
		"GIT_COMMITTER_DATE="+snapshotDate,
	)
	return git.Run(ctx, git.Invocation{Directory: i.repository.root, Arguments: arguments, Environment: environment})
}

// callerEnvironment is the process environment without the variables that would point git at
// another repository, work tree or index than the directory names (they are set inside a git
// hook, for example).
func callerEnvironment() []string {
	return git.Without(os.Environ(), func(name string) bool {
		switch name {
		case "GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_PREFIX", "GIT_COMMON_DIR",
			"GIT_OBJECT_DIRECTORY", "GIT_ALTERNATE_OBJECT_DIRECTORIES", "GIT_NAMESPACE":
			return true
		default:
			return false
		}
	})
}

// copyFile copies source to destination. A missing source (a repository whose index was never
// written) leaves destination absent, which git reads as an empty index.
func copyFile(source, destination string) (err error) {
	input, err := os.Open(source) //nolint:gosec // G304: the index path git answered for the repository
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { _ = input.Close() }()  // read-only
	output, err := os.Create(destination) //nolint:gosec // G304: a file in our own scratch directory
	if err != nil {
		return err
	}
	defer func() {
		if closeError := output.Close(); closeError != nil && err == nil {
			err = closeError
		}
	}()
	_, err = io.Copy(output, input)
	return err
}
