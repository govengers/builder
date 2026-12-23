package snapshot

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/govengers/builder/internal/git"
)

// lineFile holds a worktree's id in its git directory, lineIDBytes random bytes.
const (
	lineFile    = "builder-line"
	lineIDBytes = 16
)

// Line is where directory's worktree stands (design B127): a hash over the worktree's id and the
// current branch's name, HEAD when detached. The id is random, so nothing of this host leaves it.
func Line(ctx context.Context, directory string) (string, error) {
	gitDirectory, err := revParse(ctx, directory, "--absolute-git-dir")
	if err != nil {
		return "", fmt.Errorf("line: locate the git directory: %w", err)
	}
	id, err := worktreeID(filepath.Join(gitDirectory, lineFile))
	if err != nil {
		return "", fmt.Errorf("line: %w", err)
	}
	branch, err := branchOf(ctx, directory)
	if err != nil {
		return "", fmt.Errorf("line: read the branch: %w", err)
	}
	sum := sha256.Sum256([]byte("builder-line-1\x00" + string(id) + "\x00" + branch))
	return hex.EncodeToString(sum[:]), nil
}

// branchOf is the branch directory's HEAD names, also one without commits, or "HEAD" when it is
// detached.
func branchOf(ctx context.Context, directory string) (string, error) {
	output, err := git.Run(ctx, git.Invocation{
		Directory: directory, Arguments: []string{"symbolic-ref", "--quiet", "HEAD"},
		Environment: git.WithoutRepositoryOverrides(os.Environ()),
	})
	var exitError *git.ExitError
	if errors.As(err, &exitError) && exitError.ExitCode == 1 {
		return "HEAD", nil
	}
	if err != nil {
		return "", err
	}
	return strings.TrimPrefix(strings.TrimSuffix(string(output), "\n"), "refs/heads/"), nil
}

// worktreeID reads the worktree's id, writing it first where there is none. Two verbs at once
// agree on one id: the file is linked into place complete, and only the first link wins.
func worktreeID(path string) ([]byte, error) {
	id, err := os.ReadFile(path) //nolint:gosec // G304: a file of the repository's own git directory
	if err == nil && len(id) == lineIDBytes {
		return id, nil
	}
	if err == nil {
		return nil, fmt.Errorf("%s does not hold %d bytes; remove it", path, lineIDBytes)
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	temporary, err := os.CreateTemp(filepath.Dir(path), lineFile+"-*")
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.Remove(temporary.Name()) }()
	fresh := make([]byte, lineIDBytes)
	_, _ = rand.Read(fresh) // never fails
	_, err = temporary.Write(fresh)
	if err = errors.Join(err, temporary.Close()); err != nil {
		return nil, err
	}
	if err := os.Link(temporary.Name(), path); err != nil && !errors.Is(err, fs.ErrExist) {
		return nil, err
	}
	return os.ReadFile(path) //nolint:gosec // G304: as above
}
