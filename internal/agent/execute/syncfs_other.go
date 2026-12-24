//go:build !linux

package execute

import (
	"errors"
	"os"
)

// syncFilesystemOf has no syncfs here, so no stop marks the caches saved; agents run on Linux.
func syncFilesystemOf(*os.File) error { return errors.New("no syncfs on this system") }
