package retryafter_test

import (
	"math"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/govengers/builder/internal/retryafter"
)

func TestAHeaderNamesAWaitInSecondsOrUntilATime(t *testing.T) {
	t.Parallel()
	for value, want := range map[string]struct {
		wait  time.Duration
		known bool
	}{
		"":                              {},
		"7":                             {wait: 7 * time.Second, known: true},
		"0":                             {known: true},
		"-1":                            {},
		"soon":                          {},
		"2147483647":                    {wait: math.MaxInt32 * time.Second, known: true},
		"2147483648":                    {},
		"Wed, 21 Oct 2015 07:28:00 GMT": {known: true},
		"Fri, 31 Dec 9999 23:59:59 GMT": {wait: math.MaxInt32 * time.Second, known: true},
	} {
		wait, known := retryafter.Of(http.Header{"Retry-After": {value}})
		assert.Equal(t, want.wait, wait, value)
		assert.Equal(t, want.known, known, value)
	}
}
