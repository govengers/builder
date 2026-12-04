//go:build linux && !(amd64 || arm64)

package runner

import (
	"fmt"
	"runtime"
	"syscall"
)

// ignoreInKernel needs the kernel's struct sigaction of the architecture, written for amd64 and
// arm64 only: elsewhere Harden fails, and the runner with it, instead of passing the kernel a
// layout it reads differently.
func ignoreInKernel(syscall.Signal) error {
	return fmt.Errorf("the runner supports amd64 and arm64, not %s", runtime.GOARCH)
}

// isDefault and catchInKernel are amd64 and arm64 only, as ignoreInKernel.
func isDefault(syscall.Signal) (bool, error) {
	return false, fmt.Errorf("the runner supports amd64 and arm64, not %s", runtime.GOARCH)
}

func catchInKernel(syscall.Signal) error {
	return fmt.Errorf("the runner supports amd64 and arm64, not %s", runtime.GOARCH)
}
