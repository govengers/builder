package push

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"github.com/govengers/builder/internal/git"
)

// defaultConnectTimeout is how long the first push of a command waits for a connection.
const defaultConnectTimeout = 5 * time.Second

// requestSent is what git's trace of curl writes once a request's headers go out: by then the
// TCP connection and the TLS handshake are done. The line is git's own (http.c), not curl's.
const requestSent = "=> Send header"

// sendConnected runs git push and ends it where no request of it went out within bound of
// curl's first word, which git itself bounds only by the kernel's connect (about 2 minutes) and
// curl's handshake (5 minutes): a new git draws a new connection, past a pod that is gone
// (B181). Nothing was sent then. The failure is errSilent, which the push tries again. A git
// that writes no trace is never ended.
//
// The trace holds request headers, and not every git redacts the credential in every one (the
// HTTP/2 lines of a newer curl), so it goes through a pipe that is read for the one line and
// kept nowhere: no file, no error, no log.
func sendConnected(ctx context.Context, invocation git.Invocation, bound time.Duration) error {
	reader, writer, err := os.Pipe()
	if err != nil {
		return fmt.Errorf("push: a pipe for git's trace: %w", err)
	}
	invocation.ExtraFiles = []*os.File{writer} // git's descriptor 3
	invocation.Environment = append(invocation.Environment[:len(invocation.Environment):len(invocation.Environment)],
		"GIT_TRACE_CURL=3", "GIT_TRACE_CURL_NO_DATA=1")
	sending, end := context.WithCancelCause(ctx)
	defer end(nil)
	unconnected := fmt.Errorf("push: no connection within %s: %w", bound, errSilent)
	var watching sync.WaitGroup
	watching.Go(func() { watchForRequest(reader, bound, func() { end(unconnected) }) })
	_, err = git.Run(sending, invocation)
	// git has ended: closing both ends ends the watch, also where a helper that escaped git's
	// process group still holds the pipe
	_ = writer.Close()
	_ = reader.Close()
	watching.Wait()
	if err != nil && errors.Is(context.Cause(sending), unconnected) {
		return unconnected
	}
	return err
}

// watchForRequest drains trace, so git never waits on a full pipe, and calls late when bound
// passed since the first of it without a request sent.
func watchForRequest(trace io.Reader, bound time.Duration, late func()) {
	var due *time.Timer
	var tail []byte // the end of what was read, where the line may have begun
	buffer := make([]byte, 4096)
	sent := false
	for {
		read, err := trace.Read(buffer)
		if read > 0 && !sent {
			if due == nil {
				due = time.AfterFunc(bound, late)
			}
			tail = append(tail, buffer[:read]...)
			if bytes.Contains(tail, []byte(requestSent)) {
				sent = true
				due.Stop()
				tail = nil
			} else {
				tail = tail[:copy(tail, tail[max(0, len(tail)-len(requestSent)+1):])]
			}
		}
		if err != nil {
			break
		}
	}
	if due != nil {
		due.Stop()
	}
}
