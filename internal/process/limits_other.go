//go:build !linux

package process

import "errors"

// LimitExec runs on Linux only: the server image's platform. Elsewhere the server mirrors with
// no limit-exec (its tests run git without limits).
func LimitExec(Limits, []string) error {
	return errors.New("limit-exec: supported on Linux only")
}
