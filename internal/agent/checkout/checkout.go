// Package checkout is the agent's workspace checkout (W9a A3, B92): W8f's execute.Checkout over
// the agent's object store (hostshare, B80) and the workspace writer (internal/workspace). The
// cold path: the run's tree prepared into an empty workspace from the store the runs path fetched
// it into, its pin then let go. The apply onto a ready sandbox's base is W9b's.
package checkout

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"

	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/agent/hostshare"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/workspace"
)

// ErrNoBounds is a checkout before the leader's welcome named the workspace bounds (B82): the
// agent refuses to write a workspace it cannot bound.
var ErrNoBounds = errors.New("checkout: the leader has not named the workspace bounds yet")

// Bounds are the workspace bounds the leader's latest welcome named (B82, B71); safe for
// concurrent use.
type Bounds struct {
	mutex  sync.Mutex
	bounds model.TreeBounds
	known  bool
}

// Set takes a welcome's bounds.
func (b *Bounds) Set(bounds model.TreeBounds) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	b.bounds, b.known = bounds, true
}

// Get answers the bounds, false before any welcome named them.
func (b *Bounds) Get() (model.TreeBounds, bool) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return b.bounds, b.known
}

// Options configure a checkout: Store is the agent's object store, Home the empty home of the
// workspace's git processes, Bounds the leader's workspace bounds. All are required.
type Options struct {
	Store  *hostshare.Store
	Home   string
	Bounds *Bounds
}

// New answers the execute.Checkout of the cold path.
func New(options *Options) (execute.Checkout, error) {
	if options == nil || options.Store == nil || !filepath.IsAbs(options.Home) || options.Bounds == nil {
		return nil, errors.New("checkout: Store, an absolute Home and Bounds are required")
	}
	resolved := *options
	return resolved.checkout, nil
}

// checkout prepares the assignment's tree into the empty workspace from the agent's store (B92's
// cold fill) and lets the run's pin go, prepared or not: the workspace holds the files, and a
// failed sandbox goes with its release. A tree no workspace can hold and a workspace that does not
// match the tree are named by B92's summaries; any other failure is the preparation's.
func (o Options) checkout(ctx context.Context, assignment execute.Assignment, directory string) error {
	bounds, known := o.Bounds.Get()
	if !known {
		return ErrNoBounds
	}
	writer, err := workspace.New(&workspace.Options{Home: o.Home, MaximumEntries: bounds.MaximumEntries()})
	if err != nil {
		return err
	}
	pin := assignment.Run.String()
	defer func() {
		if err := o.Store.Unpin(context.WithoutCancel(ctx), assignment.Project, pin); err != nil {
			wideevent.FromContext(ctx).Err("checkout.unpin_error", err) // the pin stays until W9b's prune
		}
	}()
	err = writer.Prepare(ctx, workspace.Preparation{
		Source: o.Store.GitDirectory(assignment.Project), Directory: directory, Tree: assignment.Tree, Commit: assignment.Commit,
	})
	return summarized(err)
}

// summarized names B92's two summaries of a workspace's failure: the tree's fault ("the tree
// cannot be written: ...") and a workspace that does not match its tree.
func summarized(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, workspace.ErrTree):
		// The refusal's own line: a joined failure of the git processes it stopped says nothing of
		// the tree.
		message := err.Error()
		refusal, _, _ := strings.Cut(message[max(0, strings.Index(message, workspace.ErrTree.Error())):], "\n")
		return &execute.SummaryError{Summary: refusal, Err: err}
	case errors.Is(err, workspace.ErrMismatch):
		return &execute.SummaryError{Summary: workspace.ErrMismatch.Error(), Err: err}
	default:
		return fmt.Errorf("prepare the workspace: %w", err)
	}
}
