package controller

import (
	"io"

	"github.com/gin-gonic/gin"
)

// The writers and readers of the routes that stream git's protocol.

// flushingWriter sends every write to the client as it is written.
type flushingWriter struct{ writer gin.ResponseWriter }

func (f flushingWriter) Write(data []byte) (int, error) {
	written, err := f.writer.Write(data)
	if err == nil {
		f.writer.Flush()
	}
	return written, err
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
