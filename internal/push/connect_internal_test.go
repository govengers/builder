package push

import (
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
)

// The watch ends a push only where curl said something and no request went out within the bound
// of its first word.
func TestTheWatchOfGitsTrace(t *testing.T) {
	const info, sent = "== Info:   Trying 192.0.2.1:443...\n", "=> Send header: GET /x HTTP/1.1\n"
	testCases := []struct {
		name   string
		writes []string
		late   bool
	}{
		{name: "a git that says nothing is never ended"},
		{name: "a connection that hangs is late", writes: []string{info}, late: true},
		{name: "a request that went out is not", writes: []string{info, sent}},
		{name: "a line in two pieces counts", writes: []string{info + "=> Se", "nd header: GET\n"}},
		{name: "a line after much else counts", writes: []string{strings.Repeat(info, 500), sent}},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				reader, writer := io.Pipe()
				var late atomic.Bool
				watched := make(chan struct{})
				go func() {
					defer close(watched)
					watchForRequest(reader, 5*time.Second, func() { late.Store(true) })
				}()
				for _, written := range testCase.writes {
					_, _ = io.WriteString(writer, written)
				}

				time.Sleep(time.Minute)

				assert.Equal(t, testCase.late, late.Load())
				_ = writer.Close()
				<-watched
			})
		})
	}
}
