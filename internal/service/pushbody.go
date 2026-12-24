package service

import (
	"context"
	"crypto/sha256"
	"errors"
	"hash"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
)

// PackChunks is where the chunks of a push's body go while it is made (B167): all of one body in
// one transaction, which the end of body commits.
type PackChunks interface {
	WritePushedPack(ctx context.Context, receive uuid.UUID, body func(chunk func([]byte) error) error) error
}

// packWriter cuts the body PackOf makes of a push into the chunks of the record (B167); a chunk
// that cannot be written ends the making.
type packWriter struct {
	chunk   func([]byte) error
	digest  hash.Hash
	bytes   int64
	pending []byte
	sent    int
	failed  error
}

func newPackWriter(chunk func([]byte) error) *packWriter {
	return &packWriter{chunk: chunk, digest: sha256.New()}
}

// Write takes the next bytes of the body.
func (w *packWriter) Write(data []byte) (int, error) {
	taken := 0
	for len(data) > 0 {
		if len(w.pending) == model.PushedPackChunkBytes {
			w.send()
		}
		if w.failed != nil {
			return taken, w.failed
		}
		room := min(len(data), model.PushedPackChunkBytes-len(w.pending))
		w.pending = append(w.pending, data[:room]...)
		w.digest.Write(data[:room])
		w.bytes += int64(room)
		taken += room
		data = data[room:]
	}
	return taken, nil
}

// send writes the pending chunk.
func (w *packWriter) send() {
	w.failed = w.chunk(w.pending)
	w.pending = w.pending[:0]
	w.sent++
}

// errNoBody is a body that holds nothing.
var errNoBody = errors.New("the body of the push is empty")

// finish writes what is left and answers the body's header, which its caller completes with what
// the body brings.
func (w *packWriter) finish() (model.PushedPack, error) {
	switch {
	case w.failed != nil:
		return model.PushedPack{}, w.failed
	case w.bytes == 0:
		return model.PushedPack{}, errNoBody
	}
	w.send()
	pack := model.PushedPack{Chunks: w.sent, Bytes: w.bytes}
	copy(pack.SHA256[:], w.digest.Sum(nil))
	return pack, w.failed
}
