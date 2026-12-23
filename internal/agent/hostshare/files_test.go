package hostshare_test

import (
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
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
