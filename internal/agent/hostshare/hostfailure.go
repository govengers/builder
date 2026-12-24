package hostshare

import (
	"context"
	"errors"
	"slices"
)

// errFileRefused is a file's request the server refused with a status that has no name of its own.
var errFileRefused = errors.New("hostshare: the server refused the file")

// OfTheHost says whether a fetch of objects or of a file failed on the agent's own host: neither at
// the server, nor in the project's repository, nor by its caller's stop.
func OfTheHost(err error) bool {
	if err == nil {
		return false
	}
	if _, source := errors.AsType[sourceError](err); source {
		return false
	}
	elsewhere := []error{ErrCommitMissing, ErrNoRepository, ErrUnavailable, ErrHeld, ErrNoFile, ErrFileTooLarge, ErrNoServerRoom, ErrFileMismatch, errFileRefused, context.Canceled}
	return !slices.ContainsFunc(elsewhere, func(cause error) bool { return errors.Is(err, cause) })
}
