package hostshare_test

import (
	"bytes"
	"crypto/rand"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/hostshare"
	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/process"
)

// smallDisk is git whose fetches can write no file above 512 KiB, as on a full disk.
func smallDisk(t *testing.T) string {
	t.Helper()
	real, err := exec.LookPath("git")
	require.NoError(t, err)
	wrapper := filepath.Join(t.TempDir(), "git")
	script := fmt.Sprintf("#!/bin/sh\ncase \" $* \" in *\" fetch \"*) trap '' XFSZ; ulimit -f 1024;; esac\nexec '%s' \"$@\"\n", real)
	require.NoError(t, os.WriteFile(wrapper, []byte(script), 0o700)) //nolint:gosec // G306: executable
	return wrapper
}

// large is a file's content that no compression makes small, far above the sockets' buffers.
func large(t *testing.T) string {
	t.Helper()
	content := make([]byte, 16<<20)
	_, err := rand.Read(content)
	require.NoError(t, err)
	return string(content)
}

// A large pack the host cannot write fails on the host, though git hangs up while the server still
// sends; so does a small one of a later commit that a whole fetch into a new store follows.
func TestAPackTheHostCannotWriteFailsOnTheHost(t *testing.T) {
	t.Parallel()
	for name, incremental := range map[string]bool{"a first fetch": false, "a later commit's": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			server := newServerOn(t, sourceServer, "sha1")
			small := server.commit(map[string]string{"a.txt": "a\n"}, "")
			commit := server.commit(map[string]string{"a.txt": "a\n", "large": large(t)}, small)
			store := server.storeWith(t, func(options *hostshare.Options) { options.Git = smallDisk(t) })
			if incremental {
				_, err := store.Fetch(t.Context(), server.project, "first", small)
				require.NoError(t, err)
			}

			_, err := store.Fetch(t.Context(), server.project, "run", commit)

			require.Error(t, err)
			require.True(t, hostshare.OfTheHost(err), "%v", err)
		})
	}
}

// cutting ends an answer after left bytes.
type cutting struct {
	http.ResponseWriter
	left int
}

func (c *cutting) Write(data []byte) (int, error) {
	if c.left -= len(data); c.left < 0 {
		return 0, errors.New("the connection is cut") // serveUpload then aborts the answer
	}
	return c.ResponseWriter.Write(data)
}

func (c *cutting) Flush() {
	c.ResponseWriter.(http.Flusher).Flush() //nolint:forcetypeassert // httptest's writer flushes
}

// A large answer that the server ends first is the server's fault, not the host's.
func TestALargeAnswerTheServerCutsIsNotTheHosts(t *testing.T) {
	t.Parallel()
	server := newServerOn(t, sourceServer, "sha1")
	commit := server.commit(map[string]string{"large": large(t)}, "")
	repositories, err := git.New(&git.Options{Runner: process.Exec{}, Program: "git", DataDirectory: server.data, MaximumPackBytes: 1 << 30})
	require.NoError(t, err)
	intercept := func(writer http.ResponseWriter, request *http.Request) bool {
		serveUpload(repositories, &cutting{ResponseWriter: writer, left: 4 << 20}, request)
		return true
	}
	server.remote.intercept.Store(&intercept)

	_, err = server.store(t).Fetch(t.Context(), server.project, "run", commit)

	require.ErrorIs(t, err, hostshare.ErrUnavailable)
	require.False(t, hostshare.OfTheHost(err), "%v", err)
}

// A source that goes on sending bytes git rejects is at fault, not the host, though git hangs up
// before the source ends its answer.
func TestAGarbledAnswerThatKeepsComingIsNotTheHosts(t *testing.T) {
	t.Parallel()
	for name, sent := range map[string]string{"no line's length": "zzzz", "an unknown band": "0006\x09x"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			server := newServerOn(t, sourceServer, "sha1")
			commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
			server.remote.answerUploads(func(writer http.ResponseWriter) {
				writer.Header().Set("Content-Type", "application/x-git-upload-pack-result")
				_, _ = writer.Write([]byte("000dpackfile\n"))
				for range 4 << 10 { // 64 MiB at most, far above the sockets' buffers
					if _, err := writer.Write(bytes.Repeat([]byte(sent), 16<<10/len(sent))); err != nil {
						return
					}
				}
			})

			_, err := server.store(t).Fetch(t.Context(), server.project, "run", commit)

			require.Error(t, err)
			require.False(t, hostshare.OfTheHost(err), "%v", err)
		})
	}
}
