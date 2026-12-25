package push

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/govengers/builder/internal/git"
)

// defaultConnectTimeout is how long the first push of a command waits for a connection.
const defaultConnectTimeout = 5 * time.Second

// requestSent is what git's trace of curl writes once a request's headers go out: by then the
// TCP connection and the TLS handshake are done. The line is git's own (http.c), not curl's.
const requestSent = "=> Send header"

// sendConnected runs git push and ends it where no request of it went out within bound, which
// git itself bounds only by the kernel's connect (about 2 minutes) and curl's handshake (5
// minutes): a new git draws a new connection, past a pod that is gone (B181). Nothing was sent
// then. The failure is errSilent, which the push tries again. trace is git's file; it holds
// request headers, the credential redacted by git, and lies in the push's scratch directory.
func sendConnected(ctx context.Context, invocation git.Invocation, trace string, bound time.Duration) error {
	if err := os.Remove(trace); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("push: the trace of an earlier attempt: %w", err)
	}
	invocation.Environment = append(invocation.Environment[:len(invocation.Environment):len(invocation.Environment)],
		"GIT_TRACE_CURL="+trace, "GIT_TRACE_CURL_NO_DATA=1")
	sending, end := context.WithCancelCause(ctx)
	defer end(nil)
	unconnected := fmt.Errorf("push: no connection within %s: %w", bound, errSilent)
	due := time.AfterFunc(bound, func() {
		if written, err := os.ReadFile(filepath.Clean(trace)); err == nil && !bytes.Contains(written, []byte(requestSent)) {
			end(unconnected)
		}
	})
	defer due.Stop()
	_, err := git.Run(sending, invocation)
	if err != nil && errors.Is(context.Cause(sending), unconnected) {
		return unconnected
	}
	return err
}
