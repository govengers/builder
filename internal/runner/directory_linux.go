//go:build linux

package runner

import (
	"errors"
	"fmt"
	"os"
	"strconv"

	"golang.org/x/sys/unix"
)

// openJobDirectory checks the job's directory (checkJobDirectory) and opens it beneath the
// workspace by descriptor, every component resolved without following a link and never above the
// workspace (openat2 with RESOLVE_BENEATH and RESOLVE_NO_SYMLINKS, Linux 5.6 or later). The command
// starts in it through that descriptor (dirPath), so a component swapped after the check, by a
// writer of the sandbox's uid (a ready sandbox's earlier job, a fixture), cannot move the command
// out of /workspace (B130). The caller closes the file after the command started.
func openJobDirectory(workspace, relative string) (*os.File, error) {
	if err := checkJobDirectory(workspace, relative); err != nil {
		return nil, err
	}
	base, err := os.Open(workspace) //nolint:gosec // G304: the runner's own workspace
	if err != nil {
		return nil, fmt.Errorf("open the workspace: %w", err)
	}
	defer func() { _ = base.Close() }()
	name := relative
	if name == "" {
		name = "."
	}
	descriptor, err := unix.Openat2(int(base.Fd()), name, &unix.OpenHow{
		Flags: unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS,
	})
	if err != nil {
		return nil, openError(relative, err)
	}
	directory := os.NewFile(uintptr(descriptor), name)
	if unix.Faccessat(descriptor, ".", unix.X_OK, 0) != nil {
		_ = directory.Close()
		return nil, fmt.Errorf("%w: %q cannot be entered", errDirectory, relative)
	}
	return directory, nil
}

// openError splits a failed openat2 of the job's directory by its cause: a component swapped since
// the check (a link, a removal, a file, a way out) or one that cannot be read (a mode changed since
// the check) is the job's directory refused (errDirectory, `failed`); a kernel without openat2, or
// a seccomp profile that refuses it (EPERM), is the runner's own failure (B130).
func openError(relative string, err error) error {
	switch {
	case errors.Is(err, unix.ELOOP), errors.Is(err, unix.ENOENT), errors.Is(err, unix.ENOTDIR), errors.Is(err, unix.EXDEV):
		return fmt.Errorf("%w: %q changed since its check", errDirectory, relative)
	case errors.Is(err, unix.EACCES):
		return fmt.Errorf("%w: %q cannot be read", errDirectory, relative)
	case errors.Is(err, unix.ENOSYS):
		return errors.New("open the job's directory: the kernel has no openat2 (Linux 5.6 or later)")
	}
	return fmt.Errorf("open the job's directory with openat2: %w", err)
}

// dirPath names an open directory by its descriptor, as a process's working directory: the
// command's chdir follows the descriptor, not a path someone can swap.
func dirPath(directory *os.File) string {
	return "/proc/self/fd/" + strconv.Itoa(int(directory.Fd()))
}
