package cli

import (
	"errors"
	"fmt"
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
)

// exitCodeOf answers the exit code of a run that ended: its verdict, or ExitCancelled. A run in
// any other state, or finished without a known verdict, is ExitFailure: the CLI cannot say.
func exitCodeOf(state RunState, verdict Verdict) ExitCode {
	switch state {
	case RunStateWaiting, RunStateQueued, RunStateRunning:
		return ExitFailure
	case RunStateCancelled:
		return ExitCancelled
	case RunStateFinished:
		switch verdict {
		case VerdictGreen:
			return ExitGreen
		case VerdictRed:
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

// exitCodeOfError answers the exit code of a verb's error.
func exitCodeOfError(err error) ExitCode {
	var verdict *verdictError
	if errors.As(err, &verdict) {
		return verdict.code
	}
	return ExitFailure
}
