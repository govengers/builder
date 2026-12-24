package execute

import (
	"context"
	"errors"
	"fmt"
	"net"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/workspace"
)

// stepError is a preparation's failure with the step it failed at; it says what its cause says.
type stepError struct {
	stage model.PreparationStage
	cause error
}

func (e *stepError) Error() string { return e.cause.Error() }
func (e *stepError) Unwrap() error { return e.cause }

func failedAt(stage model.PreparationStage, err error) error {
	return &stepError{stage: stage, cause: err}
}

// checkoutFailed is a checkout's failure at its step. A tree that cannot be written and a leader
// that named no bounds are the same on every host: they have none.
func checkoutFailed(err error) error {
	summarized, isSummarized := errors.AsType[*SummaryError](err)
	switch {
	case errors.Is(err, workspace.ErrTree), isSummarized && summarized.Unread:
		return err
	case errors.Is(err, workspace.ErrMismatch):
		return failedAt(model.PreparationMismatch, err)
	case isSummarized:
		return failedAt(model.PreparationCheckout, err)
	}
	return failedAt(model.PreparationCheckout, fmt.Errorf("check out the workspace: %w", err))
}

// unpreparedOf is what a preparation's failure says of its step, nil for one with none: it would
// fail on every host alike.
func unpreparedOf(err error) *model.Unprepared {
	step, found := errors.AsType[*stepError](err)
	if !found {
		return nil
	}
	timedOut, isNet := errors.AsType[net.Error](err)
	return &model.Unprepared{Stage: step.stage, Timeout: errors.Is(err, context.DeadlineExceeded) || isNet && timedOut.Timeout()}
}
