package execute

import (
	"os"

	"golang.org/x/sys/unix"
)

// syncFilesystemOf writes the file system of the opened directory to the drive.
func syncFilesystemOf(directory *os.File) error {
	return unix.Syncfs(int(directory.Fd()))
}
