// Package checkout is the agent's workspace checkout (W9a A3, B92): W8f's execute.Checkout over
// the agent's object store (hostshare, B80) and the workspace writer (internal/workspace). The
// cold path: the run's tree prepared into an empty workspace from the store the runs path fetched
// it into. The pin is the runs path's, which took it: the checkout reads the store and lets
// nothing go. The apply onto a ready sandbox's base is W9b's.
package checkout

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"

	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/agent/hostshare"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/workspace"
)

// ErrNoBounds is a checkout before a welcome named the workspace bounds (B82): the agent refuses
// to write a workspace it cannot bound. A leader older than the bounds names none, so its run's
// summary says to upgrade the server before its agents (docs/deployment.md).
var ErrNoBounds = errors.New("checkout: no welcome named the workspace bounds")

// The summaries of a checkout's failures that are not the tree's: they name no path of the host,
// whose cause goes on the wide event.
const (
	summaryNoBounds = "the sandbox could not be prepared: the leader named no workspace bounds; upgrade the server before its agents"
	summaryFailed   = "the sandbox could not be prepared: the workspace could not be checked out"
)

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

// Clear forgets the bounds: a welcome that names none (an older leader, B82) leaves the checkout
// refusing until a welcome names them again.
func (b *Bounds) Clear() {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	b.bounds, b.known = model.TreeBounds{}, false
}

// Get answers the bounds, false before any welcome named them or after one named none.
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
// cold fill) within the bounds the welcome named. A tree no workspace can hold and a workspace
// that does not match the tree are named by B92's summaries; any other failure by a fixed summary,
// its cause on the wide event.
func (o Options) checkout(ctx context.Context, assignment execute.Assignment, directory string) error {
	bounds, known := o.Bounds.Get()
	if !known {
		return &execute.SummaryError{Summary: summaryNoBounds, Err: ErrNoBounds, Unread: true}
	}
	err := o.prepare(ctx, assignment, directory, bounds)
	if err != nil {
		wideevent.FromContext(ctx).Err("checkout.error", err)
	}
	return summarized(err)
}

// prepare writes the assignment's tree from the store its pin is in.
func (o Options) prepare(ctx context.Context, assignment execute.Assignment, directory string, bounds model.TreeBounds) error {
	writer, err := workspace.New(&workspace.Options{Home: o.Home, Bounds: bounds})
	if err != nil {
		return err
	}
	source, err := o.Store.Source(ctx, assignment.Project, assignment.Pin())
	if err != nil {
		return err
	}
	return writer.Prepare(ctx, workspace.Preparation{Source: source, Directory: directory, Tree: assignment.Tree, Commit: assignment.Commit})
}

// summarized names B92's two summaries of a workspace's failure, the tree's fault ("the tree
// cannot be written: ...") and a workspace that does not match its tree, and the fixed one of
// every other failure.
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
		return &execute.SummaryError{Summary: summaryFailed, Err: err}
	}
}
