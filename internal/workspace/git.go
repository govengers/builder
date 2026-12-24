package workspace

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/govengers/builder/internal/process"
)

// The empty tree's ids, the attribute source that names no attribute (B69).
const (
	emptyTreeSHA1   = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
	emptyTreeSHA256 = "6ef19b41225c5369f1c104d45d8d85efa9b057b53b14b4b9b939dd74decc5321"
)

// gitCall is one git process: in the workspace directory (its .git and work tree named outright),
// or on the git directory gitDirectory.
type gitCall struct {
	directory    string
	gitDirectory string
	// settings are git's configuration for this call alone, each "name=value".
	settings    []string
	arguments   []string
	environment []string
	stdin       io.Reader
	stdout      io.Writer
}

// run runs git with no configuration but the call's own, no hooks and no prompts (B69, B92): an
// environment built from nothing, the attributes of no file, and a process group killed whole
// when ctx ends.
func (w *Workspaces) run(ctx context.Context, call gitCall) ([]byte, error) {
	arguments := []string{
		"-c", "core.hooksPath=" + os.DevNull, "-c", "core.attributesFile=" + os.DevNull,
		"-c", "core.autocrlf=false", "-c", "core.safecrlf=false", "-c", "submodule.recurse=false",
	}
	for _, setting := range call.settings {
		arguments = append(arguments, "-c", setting)
	}
	switch {
	case call.gitDirectory != "":
		arguments = append(arguments, "--git-dir="+call.gitDirectory)
	case call.directory != "":
		// The workspace's own repository named outright: a workspace whose .git is missing never
		// resolves to a repository above it.
		arguments = append(arguments, "-C", call.directory, "--git-dir="+filepath.Join(call.directory, ".git"), "--work-tree="+call.directory)
	}
	environment := append([]string{
		"PATH=" + os.Getenv("PATH"), "HOME=" + w.home, "XDG_CONFIG_HOME=" + filepath.Join(w.home, ".config"), "LANG=C", "TZ=UTC",
		"GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=" + os.DevNull, "GIT_ATTR_NOSYSTEM=1", "GIT_TERMINAL_PROMPT=0",
	}, call.environment...)
	result, err := w.runner.Run(ctx, process.Invocation{
		Program: w.git, Arguments: append(arguments, call.arguments...), Environment: environment,
		Stdin: call.stdin, Stdout: call.stdout, OwnGroup: true,
	})
	if err != nil {
		return nil, fmt.Errorf("git %s: %w", call.arguments[0], err)
	}
	return result.Stdout, nil
}

// initRepository makes the workspace's `.git` a repository of its own: no template, so no hooks,
// and an empty configuration, so nothing of git's defaults for the host's file system (ignorecase,
// precomposeunicode) changes how the index sees the files.
func (w *Workspaces) initRepository(ctx context.Context, directory string, objectFormat string) error {
	if _, err := w.run(ctx, gitCall{arguments: []string{"init", "--quiet", "--template=", "--object-format=" + objectFormat, directory}}); err != nil {
		return fmt.Errorf("workspace: create the workspace's repository: %w", err)
	}
	configuration := filepath.Join(directory, ".git", "config")
	text := ""
	if objectFormat == "sha256" {
		// The one setting a repository of SHA-256 objects needs to be read as one.
		text = "[core]\n\trepositoryformatversion = 1\n[extensions]\n\tobjectformat = sha256\n"
	}
	if err := os.WriteFile(configuration, []byte(text), 0o600); err != nil {
		return fmt.Errorf("workspace: empty the workspace's configuration: %w", err)
	}
	return nil
}

// copyObjects packs exactly the listed objects of the source, without a revision walk, into the
// repository: `pack-objects --stdout --window=0` (stored deltas reused, none searched) into
// `index-pack --stdin` through an operating system pipe (B92). Either's failure kills both. No
// time goes into the pack that a workspace does not need: what pack-objects has to write anew, a
// loose object of the source, is not compressed (what it reuses of the source's packs stays as it
// is), and nothing is synced, since no workspace is used again after a host crash.
func (w *Workspaces) copyObjects(ctx context.Context, source, repository string, objects []string) error {
	pipes, err := openPipes(1)
	if err != nil {
		return err
	}
	pack := pipes[0]
	packing, cancel := context.WithCancel(ctx)
	defer cancel()
	packed := w.start(packing, gitCall{
		gitDirectory: source, settings: []string{"pack.compression=0"}, arguments: []string{"pack-objects", "--stdout", "--window=0", "--quiet"},
		stdin: strings.NewReader(strings.Join(objects, "\n") + "\n"), stdout: pack.writer,
	}, pack.writer)
	indexed := w.start(packing, gitCall{gitDirectory: repository, settings: []string{"core.fsync=none"}, arguments: []string{"index-pack", "--stdin"}, stdin: pack.reader}, pack.reader)
	var failures []error
	for range 2 {
		select {
		case err := <-packed:
			failures, packed = append(failures, err), nil
		case err := <-indexed:
			failures, indexed = append(failures, err), nil
		}
		if err := errors.Join(failures...); err != nil {
			cancel() // the other has nothing left to do
		}
	}
	if err := errors.Join(failures...); err != nil {
		return fmt.Errorf("workspace: copy the objects into the workspace: %w", err)
	}
	return nil
}

// pointHead points HEAD, detached, at the commit and names the commit in `.git/shallow` when it
// has a parent, which the workspace never holds: HEAD always names a commit `.git` has (B92).
func (w *Workspaces) pointHead(ctx context.Context, repository, commit string) error {
	object, err := w.run(ctx, gitCall{gitDirectory: repository, arguments: []string{"cat-file", "commit", commit}})
	if err != nil {
		return fmt.Errorf("workspace: read the commit %s: %w", commit, err)
	}
	header, _, _ := bytes.Cut(object, []byte("\n\n"))
	shallow := filepath.Join(repository, "shallow")
	if bytes.Contains(append([]byte("\n"), header...), []byte("\nparent ")) {
		if err := os.WriteFile(shallow, []byte(commit+"\n"), 0o600); err != nil {
			return fmt.Errorf("workspace: name the commit shallow: %w", err)
		}
	} else if err := os.Remove(shallow); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("workspace: remove the shallow list: %w", err)
	}
	if _, err := w.run(ctx, gitCall{gitDirectory: repository, arguments: []string{"update-ref", "--no-deref", "HEAD", commit}}); err != nil {
		return fmt.Errorf("workspace: point HEAD at %s: %w", commit, err)
	}
	return nil
}

// hashing is the git that hashes the paths it reads, NUL-ended, into the workspace's index, with
// no attribute of any file (B69). It stores none of them (`--info-only`): the workspace's objects
// come from the pack alone, so `write-tree` also says when one it looks at is not there
// (requireIndexTree).
func hashing(directory, tree string, paths io.Reader) gitCall {
	return gitCall{
		directory: directory, arguments: []string{"update-index", "--add", "--info-only", "-z", "--stdin"},
		environment: []string{"GIT_ATTR_SOURCE=" + emptyTreeOf(tree)}, stdin: paths,
	}
}

// proveEqual hashes the written paths into the workspace's index with no attribute of any file
// (B69) and requires the index to name the tree.
func (w *Workspaces) proveEqual(ctx context.Context, directory, tree string, paths []string) error {
	var input bytes.Buffer
	for _, written := range paths {
		input.WriteString(written)
		input.WriteByte(0)
	}
	if _, err := w.run(ctx, hashing(directory, tree, &input)); err != nil {
		return fmt.Errorf("workspace: hash the written files: %w", err)
	}
	return w.requireIndexTree(ctx, directory, tree)
}

// requireIndexTree requires `write-tree` to answer the tree, else as requireSameTree. It fails
// where the index names an object `.git` lacks: a file that is not the tree's, or an object of the
// tree that the pack did not bring. Never a proof then: the tree is asked for once more, lacking
// objects allowed, only to tell a mismatch from the preparation's own failure.
//
// It looks for the objects of every entry after a preparation, and of the directories an apply
// touched after that: a directory whose tree the index still has cached is not looked into, so an
// object of it that `.git` lacks goes unnoticed. The files are proven either way.
func (w *Workspaces) requireIndexTree(ctx context.Context, directory, tree string) error {
	written, err := w.run(ctx, gitCall{directory: directory, arguments: []string{"write-tree"}})
	if err == nil {
		return w.requireSameTree(ctx, directory, tree, strings.TrimSpace(string(written)))
	}
	failed := fmt.Errorf("workspace: write the index's tree: %w", err)
	if ctx.Err() != nil {
		return failed
	}
	written, err = w.run(ctx, gitCall{directory: directory, arguments: []string{"write-tree", "--missing-ok"}})
	if err != nil {
		return failed
	}
	if err := w.requireSameTree(ctx, directory, tree, strings.TrimSpace(string(written))); errors.Is(err, ErrMismatch) {
		return err
	}
	return failed
}

// requireSameTree requires the index's tree to be the tree: nothing but this package wrote the
// workspace and every file it wrote was hashed, so the index describes the workspace, and the
// tree it names proves the workspace equal to the tree. A tree whose objects carry a mode git no
// longer writes (100664, which fsck only warns about) is listed, and so written, with the mode git
// reads it as (100644), so the index's tree has another id: it is equal when git, which reads
// both trees' modes that way, finds no difference between them.
func (w *Workspaces) requireSameTree(ctx context.Context, directory, tree, got string) error {
	if got == tree {
		return nil
	}
	// Asked for an answer, not for an exit status: a git that fails says nothing of the tree.
	held, err := w.run(ctx, gitCall{directory: directory, arguments: []string{"cat-file", "--batch-check"}, stdin: strings.NewReader(tree + "^{tree}\n")})
	if err != nil {
		return fmt.Errorf("workspace: look for %s in the workspace's .git: %w", tree, err)
	}
	if strings.HasSuffix(strings.TrimSpace(string(held)), " missing") {
		return fmt.Errorf("%w: the index names %s, and %s is not in the workspace's .git", ErrMismatch, got, tree)
	}
	difference, err := w.run(ctx, gitCall{directory: directory, arguments: []string{"diff-tree", "-r", "--no-renames", "--name-only", "-z", got, tree}})
	if err != nil {
		return fmt.Errorf("workspace: compare the index's tree with %s: %w", tree, err)
	}
	if len(difference) > 0 {
		return fmt.Errorf("%w: the index names %s, not %s", ErrMismatch, got, tree)
	}
	return nil
}

// emptyTreeOf is the empty tree of the id's object format.
func emptyTreeOf(id string) string {
	if len(id) == 64 {
		return emptyTreeSHA256
	}
	return emptyTreeSHA1
}

// objectFormat is the object format of an id's length.
func objectFormat(id string) string {
	if len(id) == 64 {
		return "sha256"
	}
	return "sha1"
}
