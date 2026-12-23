// Package snapshot turns the working tree of a repository into a commit without touching the
// repository's HEAD, index or working tree (B11, B67).
package snapshot

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"unicode"

	"github.com/govengers/builder/internal/git"
	"github.com/govengers/builder/internal/model"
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

// ErrNoCommit is a commit the repository does not hold.
var ErrNoCommit = errors.New("the repository holds no such commit")

// ErrIncomplete is a commit of which the repository lacks objects (a partial clone), so its
// tree cannot be pushed.
var ErrIncomplete = errors.New("objects of its tree are not in this repository (a partial clone)")

const gitlinkMode = "160000"

// Snapshot is the commit of a working tree: P(T) of B67, the parentless commit with the fixed
// identity whose tree T is the working tree as `git add -A` sees it. The push may commit T again
// with a base as parent (CommitObject, B68); the tree is what a run judges.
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

	index := privateIndex{repository: repository, path: filepath.Join(scratch, "index"), hooks: filepath.Join(scratch, "hooks")}
	if err := os.Mkdir(index.hooks, 0o700); err != nil {
		return Snapshot{}, fmt.Errorf("snapshot: scratch directory: %w", err)
	}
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
	commit, err := writeSnapshotCommit(ctx, repository.root, tree)
	if err != nil {
		return Snapshot{}, err
	}
	return Snapshot{Commit: commit, Tree: tree}, nil
}

// OfCommit snapshots the tree of a commit that the repository at directory holds: P(T) of the
// commit's own tree, so the commit's history stays here and the working tree plays no part. A
// commit the repository lacks (a tree or blob is none) answers ErrNoCommit, a tree with a
// gitlink ErrSubmodule, one with objects not fetched yet ErrIncomplete. Replace
// refs are ignored: the tree is the named commit's.
func OfCommit(ctx context.Context, directory, commit string) (Snapshot, error) {
	tree, err := committedTree(ctx, directory, commit)
	if err != nil {
		return Snapshot{}, err
	}
	// --no-object-names and the stream: nothing of the listing, its paths least, is kept.
	missing := &missingObjects{}
	listing := committed(directory, "rev-list", "--objects", "--missing=print", "--no-object-names", tree)
	listing.Output = missing
	if _, err := git.Run(ctx, listing); err != nil {
		return Snapshot{}, fmt.Errorf("snapshot: the objects of %s: %w", commit, err)
	}
	if missing.count > 0 {
		return Snapshot{}, fmt.Errorf("snapshot: %d %w; fetch them with: git archive %s >/dev/null", missing.count, ErrIncomplete, commit)
	}
	gitlinks, err := committedGitlinks(ctx, directory, tree)
	if err != nil {
		return Snapshot{}, fmt.Errorf("snapshot: list the tree of %s: %w", commit, err)
	}
	if err := refuseGitlinks(gitlinks); err != nil {
		return Snapshot{}, err
	}
	written, err := writeSnapshotCommit(ctx, directory, tree)
	if err != nil {
		return Snapshot{}, err
	}
	return Snapshot{Commit: written, Tree: tree}, nil
}

// committedTree answers the tree the commit's object names, whether the repository holds that
// tree or not.
func committedTree(ctx context.Context, directory, commit string) (string, error) {
	output, err := git.Run(ctx, committed(directory, "rev-parse", "--verify", "--quiet", "--end-of-options", commit+"^{commit}"))
	var exitError *git.ExitError
	if errors.As(err, &exitError) && exitError.ExitCode == 1 {
		return "", fmt.Errorf("snapshot: %s: %w", commit, ErrNoCommit)
	}
	if err != nil {
		return "", fmt.Errorf("snapshot: resolve %s: %w", commit, err)
	}
	object, err := git.Run(ctx, committed(directory, "cat-file", "commit", strings.TrimSpace(string(output))))
	if err != nil {
		return "", fmt.Errorf("snapshot: read the commit %s: %w", commit, err)
	}
	header, _, _ := strings.Cut(string(object), "\n")
	tree, found := strings.CutPrefix(header, "tree ")
	if !found {
		return "", fmt.Errorf("snapshot: the commit %s names no tree", commit)
	}
	return tree, nil
}

// committed is git reading the repository's objects as they are: replace refs ignored, and
// nothing fetched that a partial clone lacks (git 2.45 and later read GIT_NO_LAZY_FETCH).
func committed(directory string, arguments ...string) git.Invocation {
	return git.Invocation{
		Directory:   directory,
		Arguments:   append([]string{"--no-replace-objects"}, arguments...),
		Environment: append(git.WithoutRepositoryOverrides(os.Environ()), "GIT_NO_LAZY_FETCH=1"),
	}
}

// committedGitlinks answers the paths of tree's gitlinks. A recursive listing expands every
// repeated subtree, so a small repository can name 10^12 entries, empty directories among them:
// it is read as a stream, directories counted (-t), and ends beyond the server's default bound
// of files (B71). The exact judgement of such a tree,
// its submodules included, is the server's.
func committedGitlinks(ctx context.Context, directory, tree string) ([]string, error) {
	listing, stop := context.WithCancel(ctx)
	defer stop()
	entries := &treeEntries{limit: model.DefaultWorkspaceMaximumFiles, full: stop}
	invocation := committed(directory, "ls-tree", "-r", "-t", "-z", "--full-tree", tree)
	invocation.Output = entries
	if _, err := git.Run(listing, invocation); err != nil && (entries.count <= entries.limit || ctx.Err() != nil) {
		return nil, err
	}
	return entries.gitlinks, nil
}

// treeEntries reads `git ls-tree -r -t -z` output entry by entry, keeps the gitlinks' paths and
// calls full once there are more than limit entries; what follows is dropped.
type treeEntries struct {
	pending  []byte
	count    int
	limit    int
	full     func()
	gitlinks []string
}

func (t *treeEntries) Write(data []byte) (int, error) {
	t.pending = append(t.pending, data...)
	for t.count <= t.limit {
		entry, rest, complete := bytes.Cut(t.pending, []byte{0})
		if !complete {
			return len(data), nil
		}
		t.gitlinks = append(t.gitlinks, gitlinkPaths(entry)...)
		t.pending = rest
		if t.count++; t.count > t.limit {
			t.full()
		}
	}
	t.pending = nil
	return len(data), nil
}

// missingObjects counts the absent objects of `git rev-list --missing=print` output, each a line
// "?<object>", as it comes.
type missingObjects struct {
	count  int
	inLine bool
}

func (m *missingObjects) Write(data []byte) (int, error) {
	for _, character := range data {
		if !m.inLine && character == '?' {
			m.count++
		}
		m.inLine = character != '\n'
	}
	return len(data), nil
}

// repository is a work tree as git resolves it from a directory inside it.
type repository struct {
	root       string
	index      string
	head       string
	hasCommits bool
}

func locate(ctx context.Context, directory string) (repository, error) {
	root, err := revParse(ctx, directory, "--show-toplevel")
	if err != nil {
		return repository{}, fmt.Errorf("snapshot: %s is not inside the working tree of a git repository: %w", directory, err)
	}
	index, err := revParse(ctx, directory, "--path-format=absolute", "--git-path", "index")
	if err != nil {
		return repository{}, fmt.Errorf("snapshot: locate the index: %w", err)
	}
	located := repository{root: root, index: index}
	head, err := revParse(ctx, root, "--verify", "--quiet", "HEAD^{commit}")
	var exitError *git.ExitError
	switch {
	case errors.As(err, &exitError) && exitError.ExitCode == 1:
		return located, nil // a repository without commits: the snapshot starts from an empty index
	case err != nil:
		return repository{}, fmt.Errorf("snapshot: resolve HEAD: %w", err)
	}
	located.head = head
	located.hasCommits = true
	return located, nil
}

// revParse answers one value of `git rev-parse`. One value per call, cut only at its last line
// break, so a path that holds a line break stays whole.
func revParse(ctx context.Context, directory string, arguments ...string) (string, error) {
	output, err := git.Run(ctx, git.Invocation{
		Directory:   directory,
		Arguments:   append([]string{"rev-parse"}, arguments...),
		Environment: git.WithoutRepositoryOverrides(os.Environ()),
	})
	if err != nil {
		return "", err
	}
	return strings.TrimSuffix(string(output), "\n"), nil
}

// privateIndex is the index of one snapshot, a file of its own (GIT_INDEX_FILE), never the
// caller's.
type privateIndex struct {
	repository repository
	path       string
	// hooks is an empty directory: no hook of the caller (post-index-change) runs on the private
	// index.
	hooks string
}

// seedFromHead fills the private index with HEAD's tree. It starts from a copy of the caller's
// index so that `read-tree -m` keeps the stat data of every entry whose content equals HEAD's:
// `add -A` then hashes only the files that changed, not the whole tree. The copy keeps the
// index's modification time, which git's racy-entry check compares the entries with.
func (i privateIndex) seedFromHead(ctx context.Context) error {
	if !i.repository.hasCommits {
		return nil
	}
	if err := copyFile(i.repository.index, i.path); err != nil {
		return fmt.Errorf("snapshot: copy the index: %w", err)
	}
	if _, err := i.git(ctx, "read-tree", "-m", i.repository.head); err != nil {
		// The caller's index cannot be merged (an unresolved conflict): seed without its stat data.
		if _, err := i.git(ctx, "read-tree", i.repository.head); err != nil {
			return fmt.Errorf("snapshot: read HEAD into the private index: %w", err)
		}
	}
	return i.clearHidingFlags(ctx)
}

// clearHidingFlags drops the flags with which the caller hides files from `add`: every
// assume-unchanged flag, and the skip-worktree flag of every file that is in the working tree. A
// skip-worktree file that is absent (a sparse checkout) keeps its flag and so HEAD's content.
func (i privateIndex) clearHidingFlags(ctx context.Context) error {
	listing, err := i.git(ctx, "ls-files", "-v", "-z")
	if err != nil {
		return fmt.Errorf("snapshot: list the private index: %w", err)
	}
	hidden := hiddenPaths(listing, func(path string) bool {
		_, err := os.Lstat(filepath.Join(i.repository.root, path))
		return err == nil
	})
	// One flag per call: update-index applies only the last of two flags given with --stdin.
	if err := i.clearFlag(ctx, "--no-assume-unchanged", hidden.assumeUnchanged); err != nil {
		return err
	}
	return i.clearFlag(ctx, "--no-skip-worktree", hidden.skipWorktree)
}

func (i privateIndex) clearFlag(ctx context.Context, flag string, paths []string) error {
	if len(paths) == 0 {
		return nil
	}
	input := strings.NewReader(strings.Join(paths, "\x00") + "\x00")
	if _, err := i.gitWithInput(ctx, input, "update-index", flag, "-z", "--stdin"); err != nil {
		return fmt.Errorf("snapshot: clear the flags that hide files: %w", err)
	}
	return nil
}

// flaggedPaths are the entries whose flags hide a change from `add`.
type flaggedPaths struct {
	assumeUnchanged []string
	skipWorktree    []string
}

// hiddenPaths answers the paths of `git ls-files -v -z` output ("<tag> <path>\0" per entry)
// whose flags hide a change from `add`: a lower-case tag is assume-unchanged, the tag S
// skip-worktree, which counts only for a path present in the working tree.
func hiddenPaths(listing []byte, present func(path string) bool) flaggedPaths {
	var hidden flaggedPaths
	for _, entry := range splitEntries(listing) {
		tag, path, found := strings.Cut(entry, " ")
		if !found || tag == "" {
			continue
		}
		if unicode.IsLower(rune(tag[0])) {
			hidden.assumeUnchanged = append(hidden.assumeUnchanged, path)
		}
		if strings.EqualFold(tag, "S") && present(path) {
			hidden.skipWorktree = append(hidden.skipWorktree, path)
		}
	}
	return hidden
}

// stageWorkingTree stages the working tree as it is. --sparse (git 2.35) also stages a file
// outside a sparse checkout's cone that is in the working tree; an entry absent by sparseness
// keeps its skip-worktree flag and so HEAD's content (clearHidingFlags).
func (i privateIndex) stageWorkingTree(ctx context.Context) error {
	if _, err := i.git(ctx, "add", "--sparse", "--all"); err != nil {
		return fmt.Errorf("snapshot: stage the working tree: %w", err)
	}
	return nil
}

func (i privateIndex) refuseGitlinks(ctx context.Context) error {
	output, err := i.git(ctx, "ls-files", "--stage", "-z")
	if err != nil {
		return fmt.Errorf("snapshot: list the private index: %w", err)
	}
	return refuseGitlinks(gitlinkPaths(output))
}

// refuseGitlinks answers ErrSubmodule when the tree holds a gitlink.
func refuseGitlinks(gitlinks []string) error {
	if len(gitlinks) > 0 {
		return fmt.Errorf("snapshot: %s: %w", strings.Join(gitlinks, ", "), ErrSubmodule)
	}
	return nil
}

// gitlinkPaths answers the paths of the gitlink entries in `git ls-files --stage -z` or
// `git ls-tree -r -z` output ("<mode> <...>\t<path>\0" per entry).
func gitlinkPaths(listing []byte) []string {
	var gitlinks []string
	for _, entry := range splitEntries(listing) {
		if strings.HasPrefix(entry, gitlinkMode+" ") {
			_, path, _ := strings.Cut(entry, "\t")
			gitlinks = append(gitlinks, path)
		}
	}
	return gitlinks
}

// splitEntries splits NUL-terminated output into its entries.
func splitEntries(listing []byte) []string {
	return strings.FieldsFunc(string(listing), func(character rune) bool { return character == 0 })
}

func (i privateIndex) writeTree(ctx context.Context) (string, error) {
	output, err := i.git(ctx, "write-tree")
	if err != nil {
		return "", fmt.Errorf("snapshot: write the tree: %w", err)
	}
	return strings.TrimSpace(string(output)), nil
}

// writeSnapshotCommit writes P(T) into the object database of the repository at directory and
// answers its id. The bytes are CommitObject's, hashed by git as they are, so no configuration
// of the caller (signing, encoding, hooks) can change them.
func writeSnapshotCommit(ctx context.Context, directory, tree string) (string, error) {
	output, err := git.Run(ctx, git.Invocation{
		Directory:   directory,
		Arguments:   []string{"hash-object", "-w", "-t", "commit", "--stdin"},
		Environment: git.WithoutRepositoryOverrides(os.Environ()),
		Stdin:       bytes.NewReader(CommitObject(tree, "")),
	})
	if err != nil {
		return "", fmt.Errorf("snapshot: commit the tree: %w", err)
	}
	return strings.TrimSpace(string(output)), nil
}

// IsSnapshotOf says whether object, the content of a commit as `git cat-file commit` prints it,
// is P(T) of B67 for some tree T: no parent, the fixed identity, time and message, nothing else.
// A base the server advertises is used only when it is one (B68).
func IsSnapshotOf(object []byte) bool {
	header, _, found := strings.Cut(string(object), "\n")
	tree, isTree := strings.CutPrefix(header, "tree ")
	return found && isTree && string(object) == string(CommitObject(tree, ""))
}

// CommitObject is the content of a snapshot commit of tree, byte for byte (B67): without parent
// it is P(T); a parent is a base the server advertises (B68), itself a P.
func CommitObject(tree, parent string) []byte {
	signature := snapshotIdentity + " <" + snapshotEmail + "> " + snapshotDate
	parentLine := ""
	if parent != "" {
		parentLine = "parent " + parent + "\n"
	}
	return []byte("tree " + tree + "\n" + parentLine + "author " + signature + "\ncommitter " + signature + "\n\n" + snapshotMessage + "\n")
}

func (i privateIndex) git(ctx context.Context, arguments ...string) ([]byte, error) {
	return i.gitWithInput(ctx, nil, arguments...)
}

// gitWithInput runs git on the private index. A split index would write a shared index file
// into the caller's repository and a hook of the caller could change the working tree, so both
// are switched off.
func (i privateIndex) gitWithInput(ctx context.Context, input io.Reader, arguments ...string) ([]byte, error) {
	environment := append(git.WithoutRepositoryOverrides(os.Environ()), "GIT_INDEX_FILE="+i.path)
	isolated := append([]string{"-c", "core.splitIndex=false", "-c", "core.hooksPath=" + i.hooks}, arguments...)
	return git.Run(ctx, git.Invocation{Directory: i.repository.root, Arguments: isolated, Environment: environment, Stdin: input})
}

// copyFile copies source to destination with source's modification time. A missing source (a
// repository whose index was never written) leaves destination absent, which git reads as an
// empty index.
func copyFile(source, destination string) error {
	information, err := os.Stat(source)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := copyContent(source, destination); err != nil {
		return err
	}
	return os.Chtimes(destination, information.ModTime(), information.ModTime())
}

func copyContent(source, destination string) (err error) {
	input, err := os.Open(source) //nolint:gosec // G304: the index path git answered for the repository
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
