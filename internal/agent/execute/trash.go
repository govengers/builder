package execute

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// EmptyTrashCommand is `builder agent <EmptyTrashCommand> <trash>`, the one-shot container's
// command (B101): internal, never named in the usage.
const EmptyTrashCommand = "empty-trash"

// EmptyTrash removes every entry of the agent's trash, the one-shot container's work as uid 0 with
// CAP_DAC_OVERRIDE alone (B101). It refuses a path that is not absolute and clean, that is not
// `<data>/agent/trash` (a directory named trash directly in the agent's own directory), or that is a
// symlink, and it removes only below it, through os.Root: nothing it is pointed at outside the
// trash is touched.
func EmptyTrash(trash string) error {
	if !filepath.IsAbs(trash) || filepath.Clean(trash) != trash || filepath.Base(trash) != "trash" || filepath.Base(filepath.Dir(trash)) != "agent" {
		return fmt.Errorf("empty the trash: %q is not <data>/agent/trash", trash)
	}
	information, err := os.Lstat(trash)
	if err != nil {
		return fmt.Errorf("empty the trash: %w", err)
	}
	if !information.IsDir() {
		return fmt.Errorf("empty the trash: %q is no directory (a symlink is refused)", trash)
	}
	root, err := os.OpenRoot(trash)
	if err != nil {
		return fmt.Errorf("empty the trash: %w", err)
	}
	defer func() { _ = root.Close() }()
	directory, err := root.Open(".")
	if err != nil {
		return fmt.Errorf("empty the trash: %w", err)
	}
	names, err := directory.Readdirnames(-1)
	_ = directory.Close()
	if err != nil {
		return fmt.Errorf("empty the trash: %w", err)
	}
	var errs []error
	for _, name := range names {
		if err := root.RemoveAll(name); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
