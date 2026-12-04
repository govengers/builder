package origin

import "github.com/prometheus/client_golang/prometheus"

// RefusalsOf exposes the counter for the tests.
func RefusalsOf(metrics *Metrics) *prometheus.CounterVec {
	return metrics.refusals
}

// AllowHTTP lets a test's relay reach origins on plain HTTP.
func AllowHTTP(options *Options) *Options {
	options.allowHTTP = true
	return options
}
