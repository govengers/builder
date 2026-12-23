package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/govengers/builder/internal/units"
	"github.com/govengers/builder/internal/units/build"
)

// runUnits is `builder units build`, the runner's one job of a run's build (design B120): it
// needs no agent, only the sandbox's mounts, and reports a failure on standard error, the job's
// log. A failure leaves the report unwritten, which the leader reads as "the build did not
// report".
func runUnits(arguments []string) int {
	if len(arguments) != 1 || arguments[0] != "build" {
		_, _ = fmt.Fprintf(os.Stderr, "builder units: takes exactly the argument build, got %q\n", arguments) // nowhere else to report it
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	err := build.Run(ctx, build.Options{
		Log:         os.Stdout,
		Workspace:   units.WorkspaceDirectory,
		Plan:        filepath.Join(units.InputsDirectory, units.PlanName),
		Outputs:     units.OutputsDirectory,
		Go:          "go",
		Environment: os.Environ(),
	})
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "builder units build: %v\n", err) // the job's log
		return 1
	}
	return 0
}
