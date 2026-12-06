package runner

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// errDirectory is a job's directory the runner refuses (B130).
var errDirectory = errors.New("the job's directory is not a directory of the workspace")

// checkJobDirectory gives a job's directory below the workspace its clear refusal reasons (B130):
// empty is the workspace itself; otherwise it must be a clean relative path (no `..`, no leading
// `/`, no `.` or empty component) whose every component is a directory of the tree and none a
// symbolic link, also one that stays inside the tree. The reasons quote the path, so no control
// character of it reaches the run's summary. The directory the command starts in is resolved again
// by descriptor (openJobDirectory), so nothing swapped in after this check can move it.
func checkJobDirectory(workspace, relative string) error {
	if relative == "" {
		return nil
	}
	if !filepath.IsLocal(relative) || filepath.Clean(relative) != relative || relative == "." {
		return fmt.Errorf("%w: %q is not a clean relative path", errDirectory, relative)
	}
	root, err := os.OpenRoot(workspace)
	if err != nil {
		return fmt.Errorf("open the workspace: %w", err)
	}
	defer func() { _ = root.Close() }()
	prefix := ""
	for component := range strings.SplitSeq(relative, "/") {
		prefix = filepath.Join(prefix, component)
		information, err := root.Lstat(prefix)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			return fmt.Errorf("%w: %q does not exist", errDirectory, prefix)
		case err != nil:
			return fmt.Errorf("%w: %q cannot be read", errDirectory, prefix)
		case information.Mode()&fs.ModeSymlink != 0:
			return fmt.Errorf("%w: %q is a symbolic link", errDirectory, prefix)
		case !information.IsDir():
			return fmt.Errorf("%w: %q is not a directory", errDirectory, prefix)
		}
	}
	return nil
}
