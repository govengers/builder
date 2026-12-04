//go:build !linux

package process

import (
	"errors"
	"io"
)

// errLinuxOnly: limit-exec runs on Linux only, the server image's platform. Elsewhere the server
// mirrors with no limit-exec (its tests run git without limits).
var errLinuxOnly = errors.New("limit-exec: supported on Linux only")

func limitExec(Limits, []string, io.Writer) (int, error) { return 0, errLinuxOnly }

func limitChild(Limits, []string) error { return errLinuxOnly }
