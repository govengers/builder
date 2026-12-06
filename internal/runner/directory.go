package runner

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// errDirectory is a job's directory the runner refuses (B130).
var errDirectory = errors.New("the job's directory is not a directory of the workspace")

// jobDirectory resolves a job's directory below the workspace (B130): empty is the workspace
// itself; otherwise a clean relative path (no `..`, no leading `/`, no `.` or empty component, no
// trailing `/`) whose every component is a directory of the tree, none a symbolic link, checked
// through an os.Root on the workspace before execve. Nothing of the job has run yet, so the tree is
// the workspace's checkout and nothing can swap a component between the check and the exec.
func jobDirectory(workspace, relative string) (string, error) {
	if relative == "" {
		return workspace, nil
	}
	if !filepath.IsLocal(relative) || filepath.Clean(relative) != relative || relative == "." || strings.HasSuffix(relative, "/") {
		return "", fmt.Errorf("%w: %q is not a clean relative path", errDirectory, relative)
	}
	root, err := os.OpenRoot(workspace)
	if err != nil {
		return "", fmt.Errorf("open the workspace: %w", err)
	}
	defer func() { _ = root.Close() }()
	prefix := ""
	for component := range strings.SplitSeq(relative, "/") {
		prefix = filepath.Join(prefix, component)
		information, err := root.Lstat(prefix)
		if err != nil {
			return "", fmt.Errorf("%w: %q: %w", errDirectory, relative, err)
		}
		if !information.IsDir() { // a file, or a symbolic link, also one to a directory of the tree
			return "", fmt.Errorf("%w: %q: %s is not a directory", errDirectory, relative, prefix)
		}
	}
	return filepath.Join(workspace, relative), nil
}
