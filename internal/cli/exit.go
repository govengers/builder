package cli

import (
	"errors"
	"fmt"
	"time"
)

// ExitCode is the exit status of the CLI (B63).
type ExitCode int

// The exit codes of the CLI: the verdict of a run, its cancellation, or the CLI's own failure.
const (
	ExitGreen     ExitCode = 0
	ExitRed       ExitCode = 1
	ExitErrored   ExitCode = 2
	ExitCancelled ExitCode = 3
	// ExitFailure is the CLI that could not do its work: usage, configuration, transport,
	// authentication, a snapshot or push that failed, a follow that was interrupted.
	ExitFailure ExitCode = 4
	// ExitMaintenance is a push the server refused because its object collection holds the
	// project's repository past the push's budget (design B117): try again later.
	ExitMaintenance ExitCode = 5
	// ExitTimedOut is a red run its recipe's timeout ended (B132).
	ExitTimedOut ExitCode = 6
)

// exitCodeOf answers the exit code of a run that ended: its verdict, ExitTimedOut for a red by
// timeout, or ExitCancelled. A run in
// any other state, or finished without a known verdict, is ExitFailure: the CLI cannot say.
func exitCodeOf(run Run) ExitCode {
	switch run.State {
	case RunStateWaiting, RunStateQueued, RunStateRunning:
		return ExitFailure
	case RunStateCancelled:
		return ExitCancelled
	case RunStateFinished:
		switch run.Verdict {
		case VerdictGreen:
			return ExitGreen
		case VerdictRed:
			if run.TimedOut {
				return ExitTimedOut
			}
			return ExitRed
		case VerdictErrored:
			return ExitErrored
		}
	}
	return ExitFailure
}

// verdictError ends a verb with the exit code of a run that is not green, after its output was
// written.
type verdictError struct{ code ExitCode }

func (e *verdictError) Error() string { return fmt.Sprintf("exit code %d", e.code) }

// maintenanceError is a push refused by the server's object collection until a time past the
// push's budget (design B117).
type maintenanceError struct{ until time.Time }

func (e *maintenanceError) Error() string {
	return "the project's repository is under maintenance until " + e.until.Local().Format(time.RFC3339) + " at the latest; try again then"
}

// exitCodeOfError answers the exit code of a verb's error.
func exitCodeOfError(err error) ExitCode {
	var verdict *verdictError
	if errors.As(err, &verdict) {
		return verdict.code
	}
	var maintenance *maintenanceError
	if errors.As(err, &maintenance) {
		return ExitMaintenance
	}
	return ExitFailure
}
