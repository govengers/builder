package execute

import "time"

// Shortened sets the bounds the tests cannot wait for: the wait for `started` and a release's
// backoff.
func Shortened(options Options, start, backoff time.Duration) Options {
	options.startTimeout, options.releaseBackoff = start, backoff
	return options
}
