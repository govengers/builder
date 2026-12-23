// Package retryafter reads the Retry-After header of an answer (RES-003).
package retryafter

import (
	"math"
	"net/http"
	"strconv"
	"time"
)

// longest bounds what a header names, so no arithmetic on it overflows.
const longest = math.MaxInt32 * time.Second

// Of is the wait header's Retry-After names, in seconds or until a time, and whether it names one.
func Of(header http.Header) (time.Duration, bool) {
	value := header.Get("Retry-After")
	if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 && seconds <= math.MaxInt32 {
		return time.Duration(seconds) * time.Second, true
	}
	if at, err := http.ParseTime(value); err == nil {
		return min(max(time.Until(at), 0), longest), true
	}
	return 0, false
}
