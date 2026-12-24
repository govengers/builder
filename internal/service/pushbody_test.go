package service

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

func TestAPushsBodyIsKeptWholeInItsChunks(t *testing.T) {
	for name, size := range map[string]int{
		"one byte": 1, "one chunk": model.PushedPackChunkBytes, "one byte more": model.PushedPackChunkBytes + 1,
		"many chunks": 7*model.PushedPackChunkBytes + 17,
	} {
		t.Run(name, func(t *testing.T) {
			content := bytes.Repeat([]byte("0123456789abcdef!"), size/17+1)[:size]
			var chunks [][]byte
			body := newPackWriter(func(chunk []byte) error {
				chunks = append(chunks, bytes.Clone(chunk))
				return nil
			})
			for rest := content; len(rest) > 0; { // as a stream's writes come, of any size
				step := min(len(rest), 100_000)
				taken, err := body.Write(rest[:step])
				require.NoError(t, err)
				require.Equal(t, step, taken)
				rest = rest[step:]
			}

			pack, err := body.finish()

			require.NoError(t, err)
			require.Equal(t, int64(size), pack.Bytes)
			require.Equal(t, sha256.Sum256(content), pack.SHA256)
			require.Equal(t, (size-1)/model.PushedPackChunkBytes+1, pack.Chunks)
			require.Equal(t, content, bytes.Join(chunks, nil))
		})
	}
}

func TestAChunkThatCannotBeWrittenEndsTheBody(t *testing.T) {
	writes := 0
	body := newPackWriter(func([]byte) error {
		writes++
		if writes == 2 {
			return errors.New("the database is away")
		}
		return nil
	})
	chunk := make([]byte, model.PushedPackChunkBytes)
	var failure error
	for range 4 {
		if _, err := body.Write(chunk); err != nil {
			failure = err
			break
		}
	}

	_, err := body.finish()

	require.ErrorContains(t, failure, "the database is away")
	require.ErrorContains(t, err, "the database is away")
	require.Equal(t, 2, writes, "nothing more is written after a failure")
}
