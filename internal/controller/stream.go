package controller

import (
	"context"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/model"
)

// The writers and readers of the routes that stream git's protocol.

// streamPack streams what serve writes of upload-pack. A failure after the first byte aborts the connection: an
// answer that ended well would read as complete, and git's failure as final. ctx's end (a
// leadership's) also ends a write no reader takes: git waits on it, and holds the repository.
func streamPack(ginContext *gin.Context, contentType string, serve func(ctx context.Context, output io.Writer) error) {
	header := ginContext.Writer.Header()
	header.Set("Content-Type", contentType)
	header.Set("Cache-Control", "no-cache")
	ginContext.Status(http.StatusOK)
	ctx := ginContext.Request.Context()
	we := wideevent.FromContext(ctx)
	sent := &countingWriter{writer: flushingWriter{ginContext.Writer}}
	connection := http.NewResponseController(ginContext.Writer)
	stop := atContextsEnd(ctx, func() {
		if err := connection.SetWriteDeadline(time.Now()); err != nil {
			we.Err("objects.deadline_error", err)
		}
	})
	err := serve(ctx, sent)
	if stop() && sent.count == 0 { // nothing is out yet: the error's answer still goes
		if deadlineError := connection.SetWriteDeadline(time.Now().Add(agentObjectsErrorDuration)); deadlineError != nil {
			we.Err("objects.deadline_error", deadlineError)
		}
	}
	we.Int64("objects.sent_bytes", sent.count)
	switch {
	case err == nil:
		return
	case sent.count > 0:
		we.Failure(err)
		panic(http.ErrAbortHandler)
	case errors.Is(err, model.ErrObjectsCollected):
		we.Err("objects.collected", err)
		header.Set("Retry-After", agentObjectsRetryAfter)
		header.Del("Content-Type")
		ginContext.AbortWithStatus(http.StatusServiceUnavailable)
	default:
		header.Del("Content-Type")
		writeRouteError(ginContext, err)
	}
}

// flushingWriter sends every write to the client as it is written.
type flushingWriter struct{ writer gin.ResponseWriter }

func (f flushingWriter) Write(data []byte) (int, error) {
	written, err := f.writer.Write(data)
	if err == nil {
		f.writer.Flush()
	}
	return written, err
}

// atContextsEnd calls interrupt when ctx ends before the answered stop is called. stop waits for
// a call that runs, so none touches the request's connection afterwards, and says whether there
// was one.
func atContextsEnd(ctx context.Context, interrupt func()) (stop func() (interrupted bool)) {
	done := make(chan struct{})
	cancel := context.AfterFunc(ctx, func() {
		defer close(done)
		interrupt()
	})
	return func() bool {
		if cancel() {
			return false
		}
		<-done
		return true
	}
}

// countingReader counts the bytes read through it, for the request's wide event.
type countingReader struct {
	reader io.Reader
	count  int64
}

func (c *countingReader) Read(data []byte) (int, error) {
	read, err := c.reader.Read(data)
	c.count += int64(read)
	return read, err
}

// countingWriter counts the bytes written through it.
type countingWriter struct {
	writer io.Writer
	count  int64
}

func (c *countingWriter) Write(data []byte) (int, error) {
	written, err := c.writer.Write(data)
	c.count += int64(written)
	return written, err
}
