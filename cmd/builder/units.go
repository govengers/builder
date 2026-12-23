package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/govengers/builder/internal/units"
	"github.com/govengers/builder/internal/units/build"
)

// runUnits is `builder units build [--workers=<n>]`, the runner's one job of a run's build (design B120): it
// needs no agent, only the sandbox's mounts, and reports a failure on standard error, the job's
// log. A failure leaves the report unwritten, which the leader reads as "the build did not
// report".
func runUnits(arguments []string) int {
	workers, valid := unitsBuildWorkers(arguments)
	if !valid {
		_, _ = fmt.Fprintf(os.Stderr, "builder units: takes build [%s<n>], got %q\n", units.WorkersFlag, arguments) // nowhere else to report it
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
		Workers:     workers,
	})
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "builder units build: %v\n", err) // the job's log
		return 1
	}
	return 0
}

// unitsBuildWorkers reads the command's arguments: "build", and how many compiles the agent lets
// run at once, one when it names none.
func unitsBuildWorkers(arguments []string) (int, bool) {
	switch {
	case len(arguments) == 1 && arguments[0] == "build":
		return 1, true
	case len(arguments) == 2 && arguments[0] == "build":
		given, found := strings.CutPrefix(arguments[1], units.WorkersFlag)
		workers, err := strconv.Atoi(given)
		return workers, found && err == nil && workers > 0
	}
	return 0, false
}
