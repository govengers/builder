package hostshare_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/hostshare"
)

// filesOf are Files against a server that handles as told, with waits a test can sit through.
func filesOf(t *testing.T, handle http.HandlerFunc) hostshare.Files {
	t.Helper()
	server := httptest.NewServer(handle)
	t.Cleanup(server.Close)
	files, err := hostshare.NewServerFiles(&hostshare.ServerFilesOptions{
		ServerURL: server.URL, Key: "key", Stall: 500 * time.Millisecond, RetryFirst: time.Millisecond,
	})
	require.NoError(t, err)
	return files
}

func sourceFile(t *testing.T, content string) (string, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	digest := sha256.Sum256([]byte(content))
	return path, hex.EncodeToString(digest[:])
}

// A transfer the server or the way to it failed is tried again, a refusal is not.
func TestAFailedTransferIsTriedAgainAndARefusalIsNot(t *testing.T) {
	t.Parallel()
	path, hash := sourceFile(t, "content")
	for _, tried := range []struct {
		name     string
		status   int
		failure  error
		requests int32
	}{
		{"under maintenance", http.StatusServiceUnavailable, nil, 2},
		{"a gateway error", http.StatusBadGateway, nil, 2},
		{"a rate limit", http.StatusTooManyRequests, nil, 2},
		{"no assignment", http.StatusNotFound, hostshare.ErrNoFile, 1},
		{"other bytes", http.StatusUnprocessableEntity, hostshare.ErrFileMismatch, 1},
		{"over the bound", http.StatusRequestEntityTooLarge, hostshare.ErrFileTooLarge, 1},
		{"no room", http.StatusInsufficientStorage, hostshare.ErrNoServerRoom, 1},
	} {
		var requests atomic.Int32
		files := filesOf(t, func(writer http.ResponseWriter, request *http.Request) {
			if requests.Add(1) == 1 {
				writer.WriteHeader(tried.status)
				return
			}
			body, err := io.ReadAll(request.Body)
			if err != nil || string(body) != "content" {
				writer.WriteHeader(http.StatusUnprocessableEntity)
				return
			}
			writer.WriteHeader(http.StatusCreated)
		})

		answered, err := files.Put(t.Context(), uuid.New(), "out", path, false)

		if tried.failure == nil {
			require.NoError(t, err, tried.name)
			require.Equal(t, hash, answered, tried.name)
		} else {
			require.ErrorIs(t, err, tried.failure, tried.name)
		}
		require.Equal(t, tried.requests, requests.Load(), tried.name)
	}
}

// The server's Retry-After bounds the next try from below (B164).
func TestATransferWaitsAsLongAsTheServerAsks(t *testing.T) {
	t.Parallel()
	path, _ := sourceFile(t, "content")
	var first atomic.Pointer[time.Time]
	var waited atomic.Int64
	files := filesOf(t, func(writer http.ResponseWriter, _ *http.Request) {
		now := time.Now()
		if first.CompareAndSwap(nil, &now) {
			writer.Header().Set("Retry-After", "2")
			writer.WriteHeader(http.StatusTooManyRequests)
			return
		}
		waited.Store(int64(now.Sub(*first.Load())))
		writer.WriteHeader(http.StatusOK)
	})

	_, err := files.Put(t.Context(), uuid.New(), "out", path, false)

	require.NoError(t, err)
	require.GreaterOrEqual(t, time.Duration(waited.Load()), 2*time.Second)
}

// The wait a rate limit asks for is not cut to the backoff's cap (B164).
func TestATransferWaitsLongerThanItsBackoffsCapWhereAsked(t *testing.T) {
	t.Parallel()
	path, _ := sourceFile(t, "content")
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 1 {
			writer.Header().Set("Retry-After", "1")
			writer.WriteHeader(http.StatusTooManyRequests)
			return
		}
		writer.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)
	files, err := hostshare.NewServerFiles(&hostshare.ServerFilesOptions{ServerURL: server.URL, Key: "bld_key", RetryFirst: time.Millisecond, RetryCap: time.Millisecond})
	require.NoError(t, err)
	began := time.Now()

	_, err = files.Put(t.Context(), uuid.New(), "out", path, false)

	require.NoError(t, err)
	require.GreaterOrEqual(t, time.Since(began), time.Second)
}

// A 503's Retry-After is not taken: the agent's own backoff is shorter (B164).
func TestATransferKeepsItsOwnBackoffAtA503(t *testing.T) {
	t.Parallel()
	path, _ := sourceFile(t, "content")
	var requests atomic.Int32
	files := filesOf(t, func(writer http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 1 {
			writer.Header().Set("Retry-After", "20")
			writer.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		writer.WriteHeader(http.StatusOK)
	})
	bounded, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	_, err := files.Put(bounded, uuid.New(), "out", path, false)

	require.NoError(t, err)
}

// Nothing of a file is sent to a server that answers without asking for it.
func TestAPutSendsNoByteTheServerDoesNotAskFor(t *testing.T) {
	t.Parallel()
	path, _ := sourceFile(t, "content")
	var expected atomic.Value
	files := filesOf(t, func(writer http.ResponseWriter, request *http.Request) {
		expected.Store(request.Header.Get("Expect"))
		writer.WriteHeader(http.StatusOK)
	})

	_, err := files.Put(t.Context(), uuid.New(), "out", path, false)

	require.NoError(t, err)
	require.Equal(t, "100-continue", expected.Load())
}

// A cut or stalled answer is asked for again, and nothing is written until the whole file came.
func TestACutOrStalledDownloadIsAskedForAgain(t *testing.T) {
	t.Parallel()
	_, hash := sourceFile(t, "content")
	for name, fail := range map[string]func(writer http.ResponseWriter, request *http.Request){
		"cut": func(writer http.ResponseWriter, _ *http.Request) {
			writer.Header().Set("Content-Length", "7")
			_, _ = writer.Write([]byte("cont"))
		},
		"stalled": func(writer http.ResponseWriter, request *http.Request) {
			writer.Header().Set("Content-Length", "7")
			_, _ = writer.Write([]byte("cont"))
			writer.(http.Flusher).Flush() //nolint:forcetypeassert // the test server's
			<-request.Context().Done()
		},
	} {
		var requests atomic.Int32
		destination := filepath.Join(t.TempDir(), "got")
		files := filesOf(t, func(writer http.ResponseWriter, request *http.Request) {
			if requests.Add(1) == 1 {
				fail(writer, request)
				return
			}
			if _, err := os.Stat(destination); err == nil {
				writer.WriteHeader(http.StatusInternalServerError)
				return
			}
			_, _ = writer.Write([]byte("content"))
		})

		require.NoError(t, files.Get(t.Context(), uuid.New(), hash, destination, false), name)

		got, err := os.ReadFile(destination) //nolint:gosec // G304: the test's file
		require.NoError(t, err)
		require.Equal(t, "content", string(got), name)
		require.Equal(t, int32(2), requests.Load(), name)
		entries, err := os.ReadDir(filepath.Dir(destination))
		require.NoError(t, err)
		require.Len(t, entries, 1, "%s leaves no temporary file", name)
	}
}

// A file with other bytes than its hash's is not written.
func TestADownloadWithOtherBytesIsNotWritten(t *testing.T) {
	t.Parallel()
	_, hash := sourceFile(t, "content")
	files := filesOf(t, func(writer http.ResponseWriter, _ *http.Request) { _, _ = writer.Write([]byte("contenu")) })
	directory := t.TempDir()

	err := files.Get(t.Context(), uuid.New(), hash, filepath.Join(directory, "got"), false)

	require.ErrorIs(t, err, hostshare.ErrFileMismatch)
	entries, err := os.ReadDir(directory)
	require.NoError(t, err)
	require.Empty(t, entries)
}

// A link or a pipe in the file's place sends nothing: a job cannot have the agent upload a file of
// the host.
func TestAPutReadsARegularFileAlone(t *testing.T) {
	t.Parallel()
	path, _ := sourceFile(t, "content")
	link, pipe := filepath.Join(t.TempDir(), "link"), filepath.Join(t.TempDir(), "pipe")
	require.NoError(t, os.Symlink(path, link))
	require.NoError(t, syscall.Mkfifo(pipe, 0o600))
	files := filesOf(t, func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusInternalServerError)
	})

	for _, refused := range []string{link, pipe, t.TempDir()} {
		_, err := files.Put(t.Context(), uuid.New(), "out", refused, false)

		require.Error(t, err, refused)
		require.NotErrorIs(t, err, hostshare.ErrUnavailable, refused)
	}
}

// Nothing is kept of a transfer that ended, or of a wait for one.
func TestAnEndedTransferLeavesNoTurn(t *testing.T) {
	t.Parallel()
	_, hash := sourceFile(t, "content")
	asked, answer := make(chan struct{}, 1), make(chan struct{})
	files := filesOf(t, func(writer http.ResponseWriter, _ *http.Request) {
		asked <- struct{}{}
		<-answer
		writer.WriteHeader(http.StatusNotFound)
	})
	running := make(chan error, 1)
	go func() {
		running <- files.Get(t.Context(), uuid.New(), hash, filepath.Join(t.TempDir(), "got"), false)
	}()
	<-asked
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, files.Get(ended, uuid.New(), hash, filepath.Join(t.TempDir(), "other"), false), context.Canceled)
	require.Equal(t, 1, hostshare.Transfers(files))

	close(answer)

	require.ErrorIs(t, <-running, hostshare.ErrNoFile)
	require.Zero(t, hostshare.Transfers(files))
}
