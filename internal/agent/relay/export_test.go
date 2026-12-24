package relay

import "time"

// WithSettledBound shortens how long a settled pair's copy may run on.
func WithSettledBound(options Options, bound time.Duration) Options {
	options.settledBound = bound
	return options
}

// AwaitClosing waits until Close has begun.
func AwaitClosing(r *Relay) { <-r.closing }
